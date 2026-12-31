# 21 · Game master: break-fix levels (no spoilers on this page)

## How to play
1. Run the lab against the cluster: `just lab-k8s`, open <http://localhost:8800>, find the
   **Game master** card.
2. Pick a level. The lab breaks **one** thing in the real `tier0` pipeline (the proven data is
   never touched) and shows you only the pager message. A timer starts.
3. Investigate like on call: `kubectl`, `curl`, Grafana (`<node-ip>:30300`), Prometheus
   (`<node-ip>:30900`), logs, the lab. Write down every hypothesis, including the wrong ones.
4. Fix it with the same tools, then press **Check my fix**: the lab tests the *system* (e.g. "does
   the API answer 200?"), not your commands.
5. Stuck? **Hint** reveals one hint at a time. **Show solution** explains the cause, how to find it,
   the fix, and why GitOps didn't catch it. **Give up** reverts the fault.
6. After each level: write it up in `incidents/NNN-…md` (template): symptom, impact, timeline,
   hypotheses, root cause, fix, evidence. That write-up is your interview story.

| level | stars | what you'll practise (vaguely) |
|---|---|---|
| Nobody home | ⭐ | reading Kubernetes state |
| Cold cache | ⭐⭐ | "correct but slow" |
| The wall | ⭐⭐ | a dependency you can't reach |
| No phone book | ⭐⭐⭐ | reading error messages exactly |
| Asleep | ⭐⭐⭐ | operators |

Don't open `tools/lab/gamemaster.py` (the levels live there) or `.gamemaster/` (the log of what
was injected). Progress (time, hints used) is saved per level and shown on the buttons.

## Rules of the game
- One level at a time; starting another reverts the current one.
- Faults are reversible; "Give up" always restores the system.
- The T01 load copy (`tier0-load`) isn't part of the game.

## Files
`tools/lab/gamemaster.py` (spoilers) · `tools/lab/lab.py` (`/api/game/*`) · `tools/lab/index.html` (the card)
