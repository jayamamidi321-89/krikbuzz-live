# Architecture
    Browser <-- REST + WebSocket --> Node server (API, hub, simulator) --> MongoDB
                                                   |--> Gemini

## Data model
users(email, name, salt, pw, role), balls(seq, game, innings, over, runs, score, state, commentary),
predictions(uid, game, innings, over, bucket, points), chat(name, text, at)

## Key points
- Reconnect: the client sends its last seq. Live messages are queued while missed balls are replayed in order.
- No invented stats: code computes the facts; answers containing a number not in the facts are refused.
- Trade-off: one server is simple, but the hub, simulator and rate limit live in memory.
- At 100,000 fans the single process breaks first (fan-out and replay). Next step: several hubs with Redis pub/sub and one separate simulator.
