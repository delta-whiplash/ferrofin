#!/usr/bin/env bats
# Tests for scripts/check-requirements.sh: the id-set check and the proof matching,
# driven with a throwaway specification, requirements file and a fake `cargo`.

setup() {
  TMP="$BATS_TEST_TMPDIR"
  mkdir -p "$TMP/bin"
  SPEC="$TMP/spec.md"
  REQS="$TMP/requirements.txt"
  printf '# Spec\n\n| PG-01 | thing | proof |\n| HA-02 | other | proof |\n' > "$SPEC"
  printf 'PG-01 todo\nHA-02 todo\n' > "$REQS"
  # `cargo nextest list --workspace --message-format json` prints one JSON object per test.
  cat > "$TMP/bin/cargo" <<'EOF'
#!/bin/sh
printf '%s\n' '{"type":"test","name":"pg_01_roundtrip"}'
EOF
  chmod +x "$TMP/bin/cargo"
  PATH="$TMP/bin:$PATH"
  SCRIPT="$BATS_TEST_DIRNAME/../check-requirements.sh"
  export REQUIREMENTS_SPEC="$SPEC" REQUIREMENTS_FILE="$REQS"
}

@test "all todo passes and reports the counts" {
  run "$SCRIPT"
  [ "$status" -eq 0 ]
  [[ "$output" == *"0 proof, 2 todo"* ]]
}

@test "a proof with a matching test passes" {
  printf 'PG-01 proof\nHA-02 todo\n' > "$REQS"
  run "$SCRIPT"
  [ "$status" -eq 0 ]
}

@test "a proof without a matching test fails" {
  printf 'PG-01 todo\nHA-02 proof\n' > "$REQS"
  run "$SCRIPT"
  [ "$status" -eq 1 ]
  [[ "$output" == *"no test proves HA-02"* ]]
}

@test "an id in the spec but not the requirements file fails" {
  printf 'PG-01 todo\n' > "$REQS"
  run "$SCRIPT"
  [ "$status" -eq 1 ]
  [[ "$output" == *"missing from"* ]]
}

@test "an id in the requirements file but not the spec fails" {
  printf 'PG-01 todo\nHA-02 todo\nDT-09 todo\n' > "$REQS"
  run "$SCRIPT"
  [ "$status" -eq 1 ]
  [[ "$output" == *"not in the specification: DT-09"* ]]
}
