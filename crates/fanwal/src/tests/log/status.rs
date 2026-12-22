use super::*;

#[test]
fn each_status_maps_to_its_public_one() {
    assert_eq!(LogStatus::from(Status::Open), LogStatus::Open, "open");
    assert_eq!(LogStatus::from(Status::Failed), LogStatus::Failed, "failed");
    assert_eq!(LogStatus::from(Status::Closed), LogStatus::Closed, "closed");
}
