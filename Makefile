.PHONY: check fmt lint docs test examples

check: fmt lint docs test examples
	python3 -B scripts/test_capacity_report.py
	python3 scripts/check_quickstart.py

fmt:
	cargo fmt --all -- --check

lint:
	cargo clippy --workspace --all-features --all-targets --locked -- -D warnings

docs:
	RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace --all-features --locked

test:
	cargo test --locked --workspace --all-features

examples:
	cargo run --locked -p schedlock --example once
	cargo run --locked -p schedlock --example operations
