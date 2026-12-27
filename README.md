# Krikbuzz Live
Real-time cricket match centre with AI. Node, Express, ws, MongoDB, Gemini.

## Setup
1. `npm install`
2. Set the variables in `.env.example` in your shell or host.
3. `npm start`, then open http://localhost:3000

## Test logins
Sign up on the page. The account using ADMIN_EMAIL is admin. (Add your test logins here.)

## Feature status
Built: auth and roles, live feed, replay, predictions, leaderboard, chat with moderation, AI commentary, Ask the match.
Limits: when the AI is busy or rate limited, a ball keeps a plain template line. Numbers written as words are not checked by the guardrail.
Not built: automated tests, Redis scaling, innings summary, bonus features.

## AI usage log
Claude wrote the first version of the code. (Add what you changed and tested.)
