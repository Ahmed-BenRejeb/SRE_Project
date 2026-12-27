# 14 · What went wrong along the way (your interview stories)

Every one of these really happened. Journals so far: `incidents/001` (ledger OOM), `002` (8 s freeze), `003` (reply lost). Each is a draft: rewrite its root cause and 2-minute version in your words.

## Slowly, step by step: how to work an incident

```mermaid
flowchart LR
    S["symptom<br/>what you see"]:::bad --> I["impact<br/>one number"]:::bad
    I --> H["hypotheses<br/>keep the wrong ones"]:::sim
    H --> M["measure<br/>(logs, metrics, ledger,<br/>cgroup numbers)"]:::kaf
    M -->|"wrong? next hypothesis"| H
    M --> R["root cause<br/>the mechanism"]:::trg
    R --> F["fix + before/after"]:::ok
    F --> J["journal in incidents/<br/>+ 2-minute story"]:::led
    classDef sim fill:#dbeafe,stroke:#257de0,stroke-width:2px,color:#0b2a55
    classDef ing fill:#ffe8d9,stroke:#f47230,stroke-width:2px,color:#5a2300
    classDef kaf fill:#d5f5ec,stroke:#00a383,stroke-width:2px,color:#00392c
    classDef trg fill:#dcf5dc,stroke:#008a17,stroke-width:2px,color:#063d0c
    classDef led fill:#f7ead0,stroke:#9a6400,stroke-width:2px,color:#3d2800
    classDef k8s fill:#e9e3ff,stroke:#6a4ce2,stroke-width:2px,color:#24135c
    classDef file fill:#e6e9f1,stroke:#5b6b8c,stroke-width:2px,color:#1d2433
    classDef bad fill:#fde2e2,stroke:#dc3c3d,stroke-width:2px,color:#5c0c0c
    classDef ok fill:#dcf5dc,stroke:#0a9a20,stroke-width:2px,color:#063d0c
```

1. **Write down what you see**, not what you think it is: "ledger-0 restarted, exit 137, OOMKilled".
2. **Put a number on the impact:** events lost, requests failed, seconds of downtime.
3. **List hypotheses**, and test them one at a time. Keep the wrong ones: in incident 001, the first fix was only half right, and that's the most interesting part.
4. **Measure, don't guess:** the ledger, Grafana, logs, the kernel's own memory numbers.
5. **The root cause is a mechanism** ("a temporary array of 8 bytes per id"), not a setting ("the limit was too low").
6. **Fix it, and prove it** with the same measurement before and after.
7. **Write it up**, then practise telling it in two minutes.

| # | what happened | root cause (short) | what it teaches | journal |
|---|---|---|---|---|
| 1 | Redpanda frozen 8 s: the sender counted 1 failure, but that event was stored | an in-flight idempotent record can't be cancelled; ingest waited past the sender's 5 s timeout | layered timeouts: client > server worst case; "failed" ≠ "not stored" | **002** |
| 2 | kill -9 of ingest: Kafka held 12 more events than the 202 count | Redpanda acked, the process died before replying | at-least-once delivery; dedupe by event_id makes it harmless | **003** |
| 3 | rolling update of ingest during a replay: 23 requests failed | a terminating pod still receives traffic briefly; the sender doesn't retry | the T08 "before"; fix = readiness + preStop drain + retries with dedupe | T08 |
| 4 | the ledger OOM-killed twice on its first deploy | temporary arrays growing with the id count (285 MB at 15M ids), then a 187 MB index array | measure with the kernel's numbers (cgroup `memory.peak`); don't raise the limit to hide it | **001** |
| 5 | the ledger froze (deadlock) in its first local test | an HTTP thread called the Kafka client while holding a lock, while the main thread was in `consume()` | only one thread talks to the client; never hold a lock while waiting on the network | to write |
| 6 | checkpoint writes: most ~40 ms, but some > 2.5 s in the cluster | `fsync` behind Redpanda's heavy writes on the same disk (hypothesis) | tail latency; only visible with a histogram | to investigate |
| 7 | `kubectl delete --force --grace-period=0` didn't behave like a crash | the kubelet still sends SIGTERM first | a real SIGKILL needs the container runtime (`crictl stop -t 0`) | – |
| 8 | the lab's code popups did nothing | the script looked up the popup element before it existed in the page | reproduce in a real browser before guessing | – |

## How to turn one into a journal
Copy `incidents/TEMPLATE.md` to `incidents/00N-short-title.md`. Fill: symptom · impact (a number) ·
timeline · hypotheses **including the wrong ones** · root cause (the mechanism) · fix and the
alternatives you rejected · evidence (before/after) · what breaks at 100× · the 2-minute version.
Claude can draft from the session; **you** rewrite the root cause and the 2-minute version.

## Practise
Ask Claude for **"interviewer mode"** on incident 001: it will grill you with follow-ups and score
your answers. Do it out loud.
