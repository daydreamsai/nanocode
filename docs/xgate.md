# Pay for nanocode with XGate

[XGate](https://xgate.run) is an inference router for programs that hold a wallet: it quotes each request with an HTTP 402, takes payment, and calls the model. With the `tempo/xgate/<model>` route, nanocode runs Claude through XGate (`https://api.xgate.run`) and pays for each turn from your Tempo account, with no Anthropic key or subscription.

## Install

The route is in [daydreamsai/nanocode](https://github.com/daydreamsai/nanocode). The `nanocode.xyz/install` script installs the upstream nanocodexyz build, which doesn't have it.

On macOS (Apple Silicon):

```sh
xcode-select --install
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
. "$HOME/.cargo/env"
rustup toolchain install 1.97
cargo +1.97 install --locked --git https://github.com/daydreamsai/nanocode --branch master nanocode-cli
ln -sf ~/.cargo/bin/nanocode ~/.cargo/bin/nc
command -v nc
```

`command -v nc` must print `~/.cargo/bin/nc`. If it prints `/usr/bin/nc`, that is netcat: put `~/.cargo/bin` first in `PATH`, or run `nanocode`.

With Nix: `nix profile install github:daydreamsai/nanocode`.

## Sign in

Run `nc`, type `/login tempo`, and approve in the browser. nanocode gets a Tempo ID access key that lasts 24 hours, with these spending limits on Tempo mainnet:

| Token | Limit |
| --- | --- |
| OUSD | 5.0 |
| MACH | 2.0 |
| USDC.e | 0.1 |
| pathUSD | 0.1 |

The limits cover the key's whole life, and every channel deposit and top-up counts against them. A key from a build older than the OUSD default has no OUSD limit: run `/login tempo` again after upgrading.

## Fund the account

XGate is paid in OUSD. nanocode does not swap on this route, so the Tempo account must hold OUSD (or the token you pick with `--tempo-currency`). `/account` shows the account address. Send it OUSD on Tempo mainnet. Any balance above one turn's quote works: nanocode deposits at most 2 OUSD unless `--tempo-deposit` says otherwise.

`/fund` opens the Tempo ID deposit page, which buys MACH by card. MACH pays the Tempo gateway's `tempo/` models and tools, but not XGate.

## Run

```sh
nc --model tempo/xgate/claude-sonnet-5-5
nc exec --model tempo/xgate/claude-haiku-4-5-20251001 "summarize this repository"
```

In the TUI, `/model` switches to an XGate model mid-session. `NANOCODE_MODEL=tempo/xgate/claude-sonnet-5-5` or `nc default model tempo/xgate/claude-sonnet-5-5` makes it the default. `/spend` shows what each model and tool has spent.

## Choosing models

The route is Claude-only and always runs on the Claude harness. The id after `tempo/xgate/` is XGate's own model id. `nc models` lists the XGate group, read from `https://api.xgate.run/v1/models` (models whose operations include `messages`). Mainnet lists:

- `claude-haiku-4-5-20251001`
- `claude-sonnet-5`
- `claude-sonnet-5-5`
- `claude-opus-5-5`

nanocode takes each model's output limit and context window from that listing.

## What you pay and when

1. The first request is answered 402 with a quote.
2. nanocode opens an MPP session channel on Tempo: one on-chain deposit, with gas paid by XGate.
3. Each turn is paid with an off-chain cumulative voucher. No transaction is needed per turn.
4. When the channel runs low, nanocode tops it up in one call, also with gas paid by XGate.

The deposit and each top-up is the smallest of XGate's suggested deposit, `--tempo-deposit` (default 2.0), the key's remaining spending limit, and the account's balance. If that is less than one purchase's quote, nanocode refuses before signing.

XGate charges what a turn actually used, never more than the quote. For example, a turn quoted at 0.028323 was charged 0.006892. Failed or refused inference costs nothing.

nanocode sends each paid request once. It never retries or hedges one, because a second send would be a second purchase.

## Getting your deposit back

nanocode closes the XGate channel when it exits: when you quit the TUI (Ctrl-C twice, or `/quit`) and when `nc exec` finishes. It sends the close to the path it paid on, `/providers/anthropic/v1/messages`, and prints `closed the api.xgate.run session cooperatively` once XGate accepts. XGate settles what you actually spent and refunds the rest of the deposit on chain to the same Tempo account. The refund arrives once that close transaction lands. The next run opens a new channel, with gas paid by XGate.

Exit waits at most 60 s for all its closes together, so it never hangs for long: XGate answering busy is retried every 5 s within it, a `429` is retried after its `Retry-After`, and a close request with no answer gives up after 30 s. A process killed by a signal (SIGTERM, or SIGINT to `nc exec`) exits without closing. A channel another running nanocode still pays from stays open for that process to close.

`--tempo-keep-session` keeps the channel open instead, so the next run reuses it and its remaining deposit without a new on-chain open. A later run without the flag closes it on exit.

If a close fails or nanocode exits without one, the channel stays open and the next run reuses it. If no run comes, XGate closes it for you:

- **Idle close.** XGate closes a channel one hour after its last purchase (its current mainnet setting). It uses the latest voucher it holds, settles what you actually spent, and refunds the rest of the deposit on chain to the same Tempo account. nanocode prints one line when this is the fallback: `closing the api.xgate.run session: …; it stays open for the next run, and the service closes it once idle and refunds the rest`.
- **Expired key.** The Tempo ID key expiring (after 24 hours) does not close the channel by itself. When a voucher signed by the expired key arrives, XGate refuses it, retires the channel and closes it with the voucher it already holds. The refund is the same. If no request comes, the idle close handles it.

Each `--tempo-session` name has its own channel.

## Privacy

XGate removes request metadata and caller identity before it calls Anthropic. On this route nanocode introduces itself to the model as "You are nanocode, a coding agent." XGate keeps no prompts or responses. It only delivers them live, so it can't replay an answer that was lost.

## Limits

- `max_tokens` is capped per model by XGate's listing (8192 output tokens on mainnet). `--max-output-tokens` and `--context-window` don't change this route.
- One paid request may take up to 120 s.
- Images aren't accepted.
- Prompt caching (5-minute) works.
- Responses are buffered: XGate checks each answer before sending it, and nanocode reads all of it before showing it. The reply arrives in one burst, not token by token.
- The Codex (OpenAI) harness isn't supported on XGate.

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| 429 | nanocode waits for `Retry-After`, then resends unpaid quotes (up to 3 times), top-ups and the close on exit. A paid request answered 429 is not resent: wait and send the turn again. |
| A brand-new key is refused on its first XGate channel open | XGate won't pay gas to register a key that isn't on chain yet. Register it with one small paid request on the Tempo gateway, then retry: `nc exec --model tempo/claude-haiku-4-5-20251001 "say ok"`. |
| The key expired (after 24 hours) | Run `/login tempo` to get a new key with fresh limits. |
| "the Tempo account holds … and api.xgate.run needs …" | Add that token to the account. nanocode pays XGate in it as is and does not swap. |
| "Spending limit exceeded for …" | The key's limit for that token is used up. Run `/login tempo` again. |
| A resumed XGate session fails ("credit balance is too low") | Sessions started before daydreamsai/nanocode#5 keep the old Agent SDK identity line, which XGate can't bill. Start a new session with `/new`. |

## Flags and environment variables

| Flag | Environment variable | On the XGate route |
| --- | --- | --- |
| `-m`, `--model` | `NANOCODE_MODEL` | `tempo/xgate/<model>` picks the route. |
| `--tempo-currency` | `NANOCODE_TEMPO_CURRENCY` | Token to pay in: `ousd` unless set, or `usdc.e` (key limit 0.1) or a token address. It also sets the token for the Tempo gateway, which defaults to `mach`. |
| `--tempo-deposit` | `NANOCODE_TEMPO_DEPOSIT` | Cap on the channel deposit and each top-up, in base units with 6 decimals: `2000000` (2.0) unless set. Shared with the Tempo gateway. |
| `--tempo-session` | `NANOCODE_TEMPO_SESSION` | Pay from a named channel instead of the shared one. |
| `--tempo-close-session`, `--tempo-keep-session` | `NANOCODE_TEMPO_CLOSE_SESSION`, `NANOCODE_TEMPO_KEEP_SESSION` | Close the XGate channel on exit and get the unspent deposit back (the default), or keep it open for the next run to reuse. |
| `--tempo-fee-token` | `NANOCODE_TEMPO_FEE_TOKEN` | Leave unset: XGate pays the gas. |
| `--max-output-tokens`, `--context-window` | `NANOCODE_MAX_OUTPUT_TOKENS`, `NANOCODE_CONTEXT_WINDOW` | No effect: the route uses XGate's listed limits. |
| `--hedge-floor-ms`, `--hedge-cap-percent`, `--hedge-window` | `NANOCODE_HEDGE_*` | No effect: XGate requests are never hedged. |
