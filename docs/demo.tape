# Records docs/images/demo.gif. Run from the repo root with the compose stack up:
#   docker compose up -d --build --wait && uv sync && vhs docs/demo.tape

Output docs/images/demo.gif
Set Shell "bash"
Set FontSize 15
Set Width 1200
Set Height 720
Set Padding 16
Set Theme "Catppuccin Mocha"
Set TypingSpeed 35ms

Hide
Type "export PATH=$PWD/.venv/bin:$PATH COLUMNS=110 PS1='$ ' && clear"
Enter
Show

Type "# controller + 2 workers + redis/mongo/postgres are up (docker compose up)"
Enter
Type "orx workers"
Enter
Sleep 1.5s
Type "orx run examples/suites/ci_smoke.yaml"
Enter
Sleep 9s
Type "clear; orx run examples/suites/onnx_regression_gate.yaml; echo exit=$?"
Enter
Sleep 8s
Type "clear; orx history bench tiny_cnn"
Enter
Sleep 5s
