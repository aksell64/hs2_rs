module n4f1 {
  import main(committee_size = 4, FAULTY = Set(3), BYZANTINE = Set(), FAULTY_PERCENT = 10, TIMER_PERCENT = 20).* from "./main"
}

module n7f2 {
  import main(committee_size = 7, FAULTY = Set(5, 6), BYZANTINE = Set(), FAULTY_PERCENT = 10, TIMER_PERCENT = 20).* from "./main"
}

module n4f0 {
  import main(committee_size = 4, FAULTY = Set(), BYZANTINE = Set(), FAULTY_PERCENT = 0, TIMER_PERCENT = 0).* from "./main"
}
