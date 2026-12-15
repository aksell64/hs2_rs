#!/usr/bin/env python3
import argparse
import json
import os
import re
import sys
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from analyze import committed_hashes, describe, entries, fmt, nodes_of, num, received_index, signers, state_machine_of, var  # noqa: E402

VIEWER = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'viewer.html')
MODELS = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'models.qnt')


def model_params(model):
    """committee_size and FAULTY of a model from models.qnt, None if not found."""
    try:
        text = open(MODELS).read()
    except OSError:
        return None
    m = re.search(r'module\s+' + re.escape(model) + r'\s*\{[^}]*committee_size\s*=\s*(\d+),\s*FAULTY\s*=\s*Set\(([^)]*)\)', text)
    if not m:
        return None
    return int(m.group(1)), sorted(int(x) for x in m.group(2).split(',') if x.strip())


def num_set(v):
    return sorted(num(x) for x in v['#set'])


def option(v):
    return v['value'] if v['tag'] == 'Some' else None


def qc(v):
    return {'block': num(v['block']), 'view': num(v['view']), 'signers': signers(v)}


def block(v):
    return {'hash': num(v['hash']), 'parent': num(v['parent']), 'height': num(v['height']), 'justify': qc(v['justify'])}


def node_state(n, sync):
    sm, kv = state_machine_of(n), n['kv']
    pm, c = sm['pacemaker'], sm['consensus']
    lock_timer = option(n['lock_timer'])
    state = {
        'view': num(pm['cur_view']),
        'leader': num(pm['cur_leader']),
        'proposed': num(c['proposed_view']) == num(pm['cur_view']),
        'high_qc': qc(pm['high_qc']),
        'lock': qc(c['qc_lock']),
        'voted_view': num(c['voted_view']),
        'exec_height': num(c['exec_height']),
        'exec_hash': num(c['exec_hash']),
        'committed': committed_hashes(kv),
        'stored': sorted(num(k) for k, _ in entries(kv['block_by_hash'])),
        'sent_wish': num_set(pm['sent_wish']),
        'statuses': num_set(pm['statuses']),
        'relayed_tc': num_set(pm['relayed_tc']),
        'keeper_by_view': {str(num(k)): [fmt(x) for x in v] for k, v in entries(sm['keeper']['by_view']) if v},
        'keeper_by_block': {str(num(k)): [fmt(x) for x in v] for k, v in entries(sm['keeper']['by_block']) if v},
        'votes': fmt(sm['collector']['generic_collectors']),
        'wishes': fmt(sm['collector']['timeout_collectors']),
        'queue': [fmt(x) for x in n['queue']],
        'view_timers': num_set(n['view_timers']),
        'lock_timer': num(lock_timer) if lock_timer is not None else None,
    }
    if sync is not None and 'fetches' not in sync:
        # older blocksync model without fetches/buffered/parked
        state['sync'] = {'state': fmt(sync)}
    elif sync is not None:
        state['sync'] = {
            'fetches': fmt(sync['fetches']),
            'buffered': sorted(num(k) for k, _ in entries(sync['buffered'])),
            'parked': sorted(num(k) for k, _ in entries(sync['parked'])),
            'delivered': num(sync['delivered']),
            'retries': num(sync['retries']),
            'rejected': num(sync['rejected']),
        }
    return state


def msg_kind(msg):
    return msg['tag'].removesuffix('Msg')


def picks_of(state):
    picks = state.get('mbt::nondetPicks', {})
    return {k: option(v) for k, v in picks.items() if v['tag'] == 'Some'}


class Messages:
    """Matches sends and receives using recorded packet indices; sync_net is a set."""

    def __init__(self):
        self.all = []
        self.inbox = {}
        self.sync = {}

    def new(self, step, sender, receiver, kind, text, channel):
        m = {'id': len(self.all), 'from': sender, 'to': receiver, 'kind': kind, 'text': text,
             'channel': channel, 'send': step, 'recv': None}
        self.all.append(m)
        return m['id']

    def net_step(self, step, state, prev, cur, warnings):
        for r in sorted(cur):
            old, new = prev.get(r, []), cur[r]
            ids = self.inbox.setdefault(r, [])
            index = received_index(state, r, old, new)
            remaining = old if index is None else old[:index] + old[index + 1:]
            if new[:len(remaining)] != remaining:
                warnings.append(f'step {step}: inbox of {r} changed unexpectedly, matching restarted')
                ids.clear()
                ids.extend(self.new(step, p_sender(p), r, msg_kind(p['msg']), fmt(p['msg']), 'net') for p in new)
                continue
            if index is not None:
                self.all[ids.pop(index)]['recv'] = step
            for p in new[len(remaining):]:
                ids.append(self.new(step, p_sender(p), r, msg_kind(p['msg']), fmt(p['msg']), 'net'))

    def sync_step(self, step, prev, cur):
        pk = {json.dumps(p, sort_keys=True): p for p in prev}
        ck = {json.dumps(p, sort_keys=True): p for p in cur}
        for key in pk.keys() - ck.keys():
            if key in self.sync:
                self.all[self.sync.pop(key)]['recv'] = step
        for key in sorted(ck.keys() - pk.keys()):
            p = ck[key]
            self.sync[key] = self.new(step, num(p['from']), num(p['to']), p['msg']['tag'], fmt(p['msg']), 'sync')


def p_sender(p):
    return num(p['sender'])


def seen_blocks(state):
    """`minted` if the model has it, else blocks in storages, inboxes and queues."""
    minted = var(state, 'minted')
    if minted is not None:
        return minted['#set']
    found = []
    for n in nodes_of(state).values():
        found += [b for _, b in entries(n['kv']['block_by_hash'])]
        found += [x['value']['proposal']['block'] for x in n['queue'] if x.get('tag') == 'NewProposal']
    for _, packets in entries(var(state, 'net')['inbox']):
        found += [p['msg']['value']['block'] for p in packets if p['msg']['tag'] == 'ProposalMsg']
    return found


def export(trace, source):
    states = trace['states']
    model = next((v.split('::')[0] for v in trace['vars'] if not v.startswith('mbt::')), '?')
    running = sorted(nodes_of(states[0]))
    blocks, qcs, warnings = {}, {}, []
    msgs = Messages()
    steps = []
    hosts = set(running)
    for i, s in enumerate(states):
        for b in seen_blocks(s):
            h = num(b['hash'])
            if h not in blocks:
                blocks[h] = dict(block(b), minted=i)
        for q in (var(s, 'all_qcs') or {'#set': []})['#set']:
            key = (num(q['view']), num(q['block']))
            if key not in qcs:
                qcs[key] = dict(qc(q), step=i)
        nodes = nodes_of(s)
        raw_blocksyncs = var(s, 'blocksyncs')
        if raw_blocksyncs is None:
            raw_blocksyncs = var(s, 'syncs')
        blocksyncs = {num(k): v for k, v in entries(raw_blocksyncs)} if raw_blocksyncs else {}
        action = s.get('mbt::actionTaken', 'init' if i == 0 else '?')
        picks = picks_of(s)
        actor = num(picks['id']) if 'id' in picks else None
        step = {
            'action': action,
            'actor': actor,
            'label': describe(states[i - 1], s) if i > 0 else 'initial state',
            'nodes': {str(k): node_state(v, blocksyncs.get(k)) for k, v in nodes.items()},
            'inbox': {str(num(k)): [fmt(p) for p in v] for k, v in entries(var(s, 'net')['inbox'])},
        }
        if i > 0:
            prev = states[i - 1]
            pin = {num(k): v for k, v in entries(var(prev, 'net')['inbox'])}
            cin = {num(k): v for k, v in entries(var(s, 'net')['inbox'])}
            msgs.net_step(i, s, pin, cin, warnings)
            if var(s, 'sync_net') is not None:
                msgs.sync_step(i, var(prev, 'sync_net')['#set'], var(s, 'sync_net')['#set'])
            if action == 'deliver_faulty' and 'packet' in picks:
                p = picks['packet']
                m = msgs.new(i, p_sender(p), actor, msg_kind(p['msg']), fmt(p['msg']), 'faulty')
                msgs.all[m]['recv'] = i
            if action == 'deliver_faulty_sync' and 'from' in picks:
                actor = num(picks['from'])
                step['actor'] = actor
        steps.append(step)
    params = model_params(model)
    committee, faulty = params if params else (None, [])
    hosts.update(faulty)
    for m in msgs.all:
        hosts.update((m['from'], m['to']))
    tags(steps, qcs)
    return {
        'meta': {'model': model, 'source': source, 'steps': len(states) - 1, 'running': running,
                 'hosts': sorted(hosts), 'faulty': sorted(set(faulty) | (hosts - set(running))),
                 'committee_size': committee or len(hosts), 'warnings': warnings},
        'blocks': sorted(blocks.values(), key=lambda b: b['hash']),
        'qcs': sorted(qcs.values(), key=lambda q: (q['step'], q['view'])),
        'messages': msgs.all,
        'steps': steps,
    }


def tags(steps, qcs):
    by_step = {}
    for q in qcs.values():
        by_step.setdefault(q['step'], []).append(q)
    for i, s in enumerate(steps):
        t = []
        if i in by_step and i > 0:
            t.append('qc')
        prev = steps[i - 1]['nodes'] if i > 0 else None
        if prev is not None:
            for k, n in s['nodes'].items():
                if n['exec_height'] != prev[k]['exec_height']:
                    t.append('commit')
                if n['view'] != prev[k]['view']:
                    t.append('view')
        if s['action'].startswith('fire_'):
            t.append('timer')
        if s['action'].startswith('deliver_faulty'):
            t.append('faulty')
        if s['action'].startswith('sync'):
            t.append('sync')
        if 'dropped' in s['label']:
            t.append('drop')
        s['tags'] = sorted(set(t))


def shiviz(data):
    """ShiViz log: an event line, then `host {vector clock}`. Default ShiViz regex parses it."""
    clocks = {h: {} for h in data['meta']['hosts']}
    sent = {}
    by_send, by_recv = {}, {}
    for m in data['messages']:
        by_send.setdefault(m['send'], []).append(m)
        if m['recv'] is not None:
            by_recv.setdefault(m['recv'], []).append(m)
    lines = []

    def tick(host, text, merge=()):
        c = clocks[host]
        for other in merge:
            for h, t in other.items():
                c[h] = max(c.get(h, 0), t)
        c[f'n{host}'] = c.get(f'n{host}', 0) + 1
        lines.append(text.replace('\n', ' '))
        lines.append(f'n{host} ' + json.dumps(c))
        return dict(c)

    for i, s in enumerate(data['steps']):
        if i == 0:
            continue
        outs = by_send.get(i, [])
        for m in outs:
            if m['from'] != s['actor'] and m['channel'] == 'faulty':
                sent[m['id']] = tick(m['from'], f'[{i}] send {m["text"]} to {m["to"]}')
        ins = [sent[m['id']] for m in by_recv.get(i, []) if m['id'] in sent]
        if s['actor'] is not None:
            clock = tick(s['actor'], f'[{i}] {s["label"]}', ins)
            for m in outs:
                if m['from'] == s['actor']:
                    sent[m['id']] = clock
    return '\n'.join(lines) + '\n'


def dot(data, step):
    s = data['steps'][step]
    certified = {q['block'] for q in data['qcs'] if q['step'] <= step}
    lines = ['digraph blocks {', '  rankdir=LR;', '  node [shape=box, fontname="monospace"];']
    for b in data['blocks']:
        if b['minted'] > step:
            continue
        marks = []
        for k, n in sorted(s['nodes'].items()):
            m = ''
            if b['hash'] in n['committed'] or b['hash'] == n['exec_hash']:
                m += 'C'
            if n['lock']['block'] == b['hash']:
                m += 'L'
            if n['high_qc']['block'] == b['hash']:
                m += 'H'
            if m:
                marks.append(f'{k}:{m}')
        style = 'style=bold' if b['hash'] in certified else 'style=dashed'
        label = f'b{b["hash"]} h{b["height"]}' + (r'\n' + ' '.join(marks) if marks else '')
        lines.append(f'  b{b["hash"]} [label="{label}", {style}];')
        if b['parent'] >= 0:
            lines.append(f'  b{b["parent"]} -> b{b["hash"]};')
        if b['justify']['block'] not in (b['parent'], b['hash']):
            lines.append(f'  b{b["justify"]["block"]} -> b{b["hash"]} [style=dotted, label="justify"];')
    lines.append('}')
    return '\n'.join(lines) + '\n'


def viewer_page(data):
    payload = json.dumps(data, separators=(',', ':')).replace('</', '<\\/')
    with open(VIEWER, encoding='utf-8') as f:
        return f.read().replace('const EMBEDDED = null;', f'const EMBEDDED = {payload};', 1)


def serve(page, port, step):
    content = page.encode('utf-8')

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.split('?', 1)[0] != '/':
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(content)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, format, *args):
            pass

    # Serve only the selected trace, without exposing the surrounding directory.
    with ThreadingHTTPServer(('127.0.0.1', port), Handler) as server:
        url = f'http://127.0.0.1:{server.server_port}/'
        if step is not None:
            url += f'#step={step}'
        print(f'Open trace: {url}\nPress Ctrl+C to stop the server.', flush=True)
        if not webbrowser.open(url):
            print('Could not open a browser automatically; open the URL above.', file=sys.stderr)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


def main():
    parser = argparse.ArgumentParser(description='Visualize a Quint ITF or simulator trace.')
    parser.add_argument('trace')
    parser.add_argument('--html', help='self-contained viewer with the trace inlined')
    parser.add_argument('--serve', action='store_true', help='serve the viewer on localhost and open it in a browser')
    parser.add_argument('--port', type=int, default=0, help='HTTP port for --serve (default: choose a free port)')
    parser.add_argument('--json', help='trace in the viewer format')
    parser.add_argument('--shiviz', help='log for https://bestchai.bitbucket.io/shiviz/')
    parser.add_argument('--dot', help='block tree in Graphviz format')
    parser.add_argument('--step', type=int, help='initial step for --serve, or step for --dot (default: last)')
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error('--port must be between 0 and 65535')
    trace = json.load(open(args.trace))
    # A viewer JSON (e.g. from the Rust simulator) is taken as is.
    data = trace if 'steps' in trace and 'meta' in trace else export(trace, os.path.basename(args.trace))
    if args.step is not None and not 0 <= args.step < len(data['steps']):
        parser.error(f'--step must be between 0 and {len(data["steps"]) - 1}')
    for w in data['meta']['warnings']:
        print('warning:', w, file=sys.stderr)
    if args.json:
        with open(args.json, 'w') as f:
            json.dump(data, f, separators=(',', ':'))
    if args.html or args.serve:
        page = viewer_page(data)
        if args.html:
            with open(args.html, 'w', encoding='utf-8') as f:
                f.write(page)
    if args.shiviz:
        with open(args.shiviz, 'w') as f:
            f.write(shiviz(data))
    if args.dot:
        with open(args.dot, 'w') as f:
            f.write(dot(data, data['meta']['steps'] if args.step is None else args.step))
    if args.serve:
        try:
            serve(page, args.port, args.step)
        except OSError as error:
            parser.exit(1, f'Could not serve the trace: {error}\n')


if __name__ == '__main__':
    main()
