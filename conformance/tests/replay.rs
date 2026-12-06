//! Every replay check passes on every site, and `CONFORMANCE.md` shows it.

use venuewire_conformance::replay;

#[tokio::test(flavor = "multi_thread")]
async fn every_replay_check_passes_and_conformance_md_is_current() {
    let matrix = replay::run_all().await;
    assert_eq!(matrix.failures(), 0, "\n{}", matrix.to_markdown(false));

    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../CONFORMANCE.md");
    let current = std::fs::read_to_string(path).unwrap_or_default().replace("\r\n", "\n");
    assert!(
        current == replay::document(&matrix),
        "CONFORMANCE.md is out of date; run `cargo run -p venuewire-conformance -- replay --write CONFORMANCE.md`"
    );
}
