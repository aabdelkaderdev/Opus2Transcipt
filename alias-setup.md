Run these:

```bash
mkdir -p ~/.local/bin

cat > ~/.local/bin/opus2txt <<'EOF'
#!/usr/bin/env bash
exec "/home/delatom/ITI Shit/Scripts for work/Automation Workflows/Opus2Transcript/.venv/bin/python" \
     "/home/delatom/ITI Shit/Scripts for work/Automation Workflows/Opus2Transcript/pipeline.py" "$@"
EOF

chmod +x ~/.local/bin/opus2txt
hash -r
```

Then verify from any directory:

```bash
cd /tmp && opus2txt --status
```

`~/.local/bin` is already on your PATH, so no `.bashrc` edit is needed. This is a wrapper (not a shell alias) so it also works in scripts and non-interactive shells.

If you specifically want a literal bash alias instead, append this to `~/.bashrc` and run `source ~/.bashrc`:

```bash
alias opus2txt='"/home/delatom/ITI Shit/Scripts for work/Automation Workflows/Opus2Transcript/.venv/bin/python" "/home/delatom/ITI Shit/Scripts for work/Automation Workflows/Opus2Transcript/pipeline.py"'
```
