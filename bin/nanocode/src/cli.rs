use std::{net::SocketAddr, path::PathBuf};

use nanocode_arguments::{self as arguments, Alias, Argument, Choice, Group, Matches, Parser};
use nanocode_observability::ObservabilityOutputArgs;

#[derive(Debug)]
pub struct Cli {
    pub command: Option<Command>,
    pub session: SessionArgs,
    pub observability: ObservabilityOutputArgs,
}

#[derive(Debug)]
pub enum Command {
    Hand(HandArgs),
    Sessions(SessionsArgs),
    Exec(SessionArgs),
    Models,
    Resume {
        id: Option<String>,
    },
    #[cfg(unix)]
    Cua(CuaArgs),
    Setup(SetupArgs),
    Login(LoginArgs),
    Default {
        words: Vec<String>,
    },
}

#[derive(Clone, Debug)]
pub struct LoginArgs {
    pub google: GoogleArgs,
    pub no_browser: bool,
}

impl LoginArgs {
    fn from_matches(matches: &Matches) -> Self {
        let (name, matches) = matches.subcommand().expect("login requires a subcommand");
        let mut google = GoogleArgs::from_matches(matches);
        match name {
            "google" => {}
            "antigravity" => google.auth = Some(GoogleAuthArg::Antigravity),
            "google-ai-plan" => google.auth = Some(GoogleAuthArg::GoogleAiPlan),
            "vertex" => google.auth = Some(GoogleAuthArg::Vertex),
            other => unreachable!("{other} is not a login subcommand"),
        }
        Self {
            google,
            no_browser: matches.flag("no_browser"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct SetupArgs {
    pub command: SetupCommand,
}

#[derive(Clone, Debug)]
pub enum SetupCommand {
    Google {
        google: GoogleArgs,
        model: Option<String>,
        check: bool,
        no_browser: bool,
    },
}

impl SetupArgs {
    fn from_matches(matches: &Matches) -> Self {
        let (name, matches) = matches.subcommand().expect("setup requires a subcommand");
        let command = match name {
            "google" => SetupCommand::Google {
                google: GoogleArgs::from_matches(matches),
                model: matches.text("setup_model"),
                check: matches.flag("check"),
                no_browser: matches.flag("no_browser"),
            },
            other => unreachable!("{other} is not a setup subcommand"),
        };
        Self { command }
    }
}

#[derive(Clone, Debug)]
pub struct CuaArgs {
    pub command: CuaCommand,
}

#[derive(Clone, Debug)]
pub enum CuaCommand {
    Install {
        browser: Vec<String>,
        skip_driver: bool,
    },
    Uninstall {
        browser: Vec<String>,
    },
    Status,
    #[cfg(target_os = "macos")]
    DriverMcp,
    BrowserHost {
        #[allow(dead_code)]
        args: Vec<String>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HarnessArg {
    Codex,
    Claude,
    Antigravity,
}

impl HarnessArg {
    const ALL: [Self; 3] = [Self::Codex, Self::Claude, Self::Antigravity];

    pub fn named(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "codex" | "openai" | "chatgpt" => Some(Self::Codex),
            "claude" | "anthropic" => Some(Self::Claude),
            "antigravity" | "google" | "gemini" => Some(Self::Antigravity),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Antigravity => "antigravity",
        }
    }
    const CHOICES: [Choice; 3] = [
        Choice::new("codex").help("OpenAI Codex models (ChatGPT login)"),
        Choice::new("claude").help("Anthropic Claude models (Claude Code login)"),
        Choice::new("antigravity").help(
            "Google Antigravity's engine on Gemini models (nanocode login google for a subscription, GEMINI_API_KEY, AGY_LLM_GATEWAY_URL, or Vertex AI after nanocode setup google)",
        ),
    ];
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CyberAccessProgramArg {
    Standard,
    DaybreakBlue,
    DaybreakRed,
}

impl CyberAccessProgramArg {
    const ALL: [Self; 3] = [Self::Standard, Self::DaybreakBlue, Self::DaybreakRed];
    const CHOICES: [Choice; 3] = [
        Choice::new("standard"),
        Choice::new("daybreak_blue"),
        Choice::new("daybreak_red"),
    ];
}

impl From<CyberAccessProgramArg> for nanocode::codex::CyberAccessProgram {
    fn from(program: CyberAccessProgramArg) -> Self {
        match program {
            CyberAccessProgramArg::Standard => Self::Standard,
            CyberAccessProgramArg::DaybreakBlue => Self::DaybreakBlue,
            CyberAccessProgramArg::DaybreakRed => Self::DaybreakRed,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CodexOrchestrationArg {
    CodeMode,
    Direct,
}

impl CodexOrchestrationArg {
    const ALL: [Self; 2] = [Self::CodeMode, Self::Direct];
    const CHOICES: [Choice; 2] = [
        Choice::new("code-mode")
            .help("Codex models call their tools from JavaScript cells (exec and wait)"),
        Choice::new("direct")
            .help("Codex models call their tools directly, as Codex CLI does (the default)"),
    ];
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptPickArg {
    Verifier,
    SelfCheck,
}

impl AttemptPickArg {
    const ALL: [Self; 2] = [Self::Verifier, Self::SelfCheck];
    const CHOICES: [Choice; 2] = [
        Choice::new("verifier").help("A verifier turn checks every finished attempt and picks one"),
        Choice::new("self-check").help(
            "Each attempt names a command that runs the task's checks, which runs again in its copy; the first attempt whose command exits 0 with every counted check passing wins and the rest stop, and when none does nothing is applied",
        ),
    ];
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GatewayArg {
    Openrouter,
    Vercel,
    Cloudflare,
    CloudflareGateway,
}

impl GatewayArg {
    const ALL: [Self; 4] = [
        Self::Openrouter,
        Self::Vercel,
        Self::Cloudflare,
        Self::CloudflareGateway,
    ];
    const CHOICES: [Choice; 4] = [
        Choice::new("openrouter").help("OpenRouter Responses API; key from OPENROUTER_API_KEY"),
        Choice::new("vercel").help("Vercel AI Gateway; key from AI_GATEWAY_API_KEY or VERCEL_OIDC_TOKEN"),
        Choice::new("cloudflare")
            .help("Cloudflare unified API; token from CLOUDFLARE_API_TOKEN, needs --cloudflare-account"),
        Choice::new("cloudflare-gateway").help(
            "Cloudflare AI Gateway OpenAI proxy; OPENAI_API_KEY, CF_AIG_TOKEN for stored keys, or CLOUDFLARE_API_TOKEN for Unified Billing; needs --cloudflare-account and --cloudflare-gateway",
        ),
    ];
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoogleAuthArg {
    Auto,
    Antigravity,
    GoogleAiPlan,
    ApiKey,
    Vertex,
    VertexExpress,
    Gateway,
}

impl GoogleAuthArg {
    const ALL: [Self; 7] = [
        Self::Auto,
        Self::Antigravity,
        Self::GoogleAiPlan,
        Self::ApiKey,
        Self::Vertex,
        Self::VertexExpress,
        Self::Gateway,
    ];
    const CHOICES: [Choice; 7] = [
        Choice::new("auto").help(
            "Pick the first that is configured: AGY_LLM_GATEWAY_URL, GOOGLE_GENAI_USE_VERTEXAI, GEMINI_API_KEY or GOOGLE_API_KEY, then a saved Google AI plan sign-in, then a saved Antigravity subscription, then Application Default Credentials for Vertex AI; explicit Google Cloud project, location or credential paths keep Vertex AI",
        ),
        Choice::new("antigravity").help("Opt in to unsupported Google consumer subscription access; third-party use can restrict your Antigravity or Gemini CLI access"),
        Choice::new("google-ai-plan").help("Your Google AI plan's quota through the Interactions API, after nanocode login google-ai-plan with a Google-approved OAuth client"),
        Choice::new("api-key").help("Gemini API with GEMINI_API_KEY or GOOGLE_API_KEY"),
        Choice::new("vertex").help(
            "Vertex AI with Application Default Credentials (GOOGLE_APPLICATION_CREDENTIALS, gcloud auth application-default login, the metadata server or gcloud)",
        ),
        Choice::new("vertex-express").help("Vertex AI express mode with a GOOGLE_API_KEY express key"),
        Choice::new("gateway").help("An Antigravity LLM gateway at AGY_LLM_GATEWAY_URL"),
    ];

    pub const fn method(self) -> Option<nanocode::antigravity::AuthMethod> {
        use nanocode::antigravity::AuthMethod;
        match self {
            Self::Auto => None,
            Self::Antigravity => Some(AuthMethod::Antigravity),
            Self::GoogleAiPlan => Some(AuthMethod::GoogleAiPlan),
            Self::ApiKey => Some(AuthMethod::ApiKey),
            Self::Vertex => Some(AuthMethod::Vertex),
            Self::VertexExpress => Some(AuthMethod::VertexExpress),
            Self::Gateway => Some(AuthMethod::Gateway),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RunnerModeArg {
    #[default]
    Alongside,
    Replace,
}

impl RunnerModeArg {
    const ALL: [Self; 2] = [Self::Alongside, Self::Replace];
    const CHOICES: [Choice; 2] = [
        Choice::new("alongside")
            .help("Keep local tools; the runner's workspace is reachable under /<runner-name>"),
        Choice::new("replace").help("Run every tool on the runner instead of this machine"),
    ];
}

const TIERS: [Choice; 3] = [
    Choice::new("standard"),
    Choice::new("fast"),
    Choice::new("ultrafast"),
];

const SESSION: Group = Group::new(&[
    Argument::positional("prompt", "PROMPT", Parser::Text)
        .allow_hyphen_values()
        .help("Prompt to send as soon as the session is ready"),
    Argument::value("model", "MODEL", Parser::Text)
        .short('m')
        .long("model")
        .env("NANOCODE_MODEL")
        .help(
            "Model id or alias (see 'nanocode models'); tempo/<model> runs it on the Tempo gateway, paid from your Tempo ID account; defaults to claude-opus-5-5 at xhigh thinking, or to what nc default saved",
        ),
    Argument::value("harness", "HARNESS", Parser::Choice(&HarnessArg::CHOICES))
        .long("harness")
        .help(
            "Harness to run on: its default model when --model is not given, and the harness for a tempo/ model that is not a Codex or Claude model (Codex unless set)",
        ),
    Argument::value("thinking", "THINKING", Parser::Text)
        .short('t')
        .long("thinking")
        .help("Thinking level supported by the model (none, low, medium, high, xhigh, max)"),
    Argument::value("tier", "TIER", Parser::OneOf(&TIERS))
        .long("tier")
        .help("Service tier; only tiers the model supports are accepted"),
    Argument::value("context_window", "TOKENS", Parser::U64)
        .long("context-window")
        .env("NANOCODE_CONTEXT_WINDOW")
        .help(
            "The model's context window in tokens, for a model nanocode does not know, such as one on a custom endpoint; a known model's window cannot be raised past its maximum",
        ),
    Argument::value("max_output_tokens", "TOKENS", Parser::U64)
        .long("max-output-tokens")
        .env("NANOCODE_MAX_OUTPUT_TOKENS")
        .help(
            "Longest reply in tokens the Claude harness asks for (max_tokens); Codex requests carry no reply limit, as Codex's do not",
        ),
    Argument::flag("compact_instructions")
        .long("compact-instructions")
        .env("NANOCODE_COMPACT_INSTRUCTIONS")
        .help(
            "Codex harness: send a model nanocode does not know, such as one on a custom endpoint, nanocode's compact base instructions (about 2 KB) instead of Codex's 17 KB unknown-model prompt; off unless set",
        ),
    Argument::value("working_state_budget", "TOKENS", Parser::U64)
        .long("working-state-budget")
        .env("NANOCODE_WORKING_STATE_BUDGET")
        .help(
            "Codex harness: once a session's tool results pass this many tokens, elide the oldest ones and large tool inputs into a compact working state block (files patched, commands and exit codes) until --working-state-retain tokens of results remain; off unless set",
        ),
    Argument::value("working_state_retain", "TOKENS", Parser::U64)
        .long("working-state-retain")
        .env("NANOCODE_WORKING_STATE_RETAIN")
        .help("Tokens of the newest tool results the working state keeps verbatim (defaults to half of --working-state-budget)"),
    Argument::value("hedge_floor_ms", "MS", Parser::U64)
        .long("hedge-floor-ms")
        .env("NANOCODE_HEDGE_FLOOR_MS")
        .help("Shortest wait in milliseconds for a model request's first response byte before one duplicate request is sent (defaults to 1500; the wait is the model's recent first-byte p90 when that is longer)"),
    Argument::value("hedge_cap_percent", "PERCENT", Parser::U64)
        .long("hedge-cap-percent")
        .env("NANOCODE_HEDGE_CAP_PERCENT")
        .help("Most duplicate model requests, as a percent of the model's recent requests (defaults to 10; 0 sends none)"),
    Argument::value("hedge_window", "REQUESTS", Parser::U64)
        .long("hedge-window")
        .env("NANOCODE_HEDGE_WINDOW")
        .help("Recent requests per model that set the first-byte p90 and the duplicate request cap (defaults to 100)"),
    Argument::value("cyber_access_program", "PROGRAM", Parser::Choice(&CyberAccessProgramArg::CHOICES))
        .long("cyber-access-program")
        .help(
            "Request an experimental Cyber access program on Codex models (OpenAI only, not with --gateway), as Codex's --cyber-access-program; omit to use server defaults",
        ),
    Argument::value("workspace", "WORKSPACE", Parser::Path)
        .short('C')
        .long("cd")
        .help("Workspace directory (defaults to the current directory)"),
    Argument::optional_value("resume", "SESSION_ID", Parser::Text)
        .short('r')
        .long("resume")
        .help("Resume a saved session; without an id, pick one interactively"),
    Argument::value("reload_state", "RELOAD_STATE", Parser::Path)
        .long("reload-state")
        .hidden(),
    Argument::flag("continue_last")
        .short('c')
        .long("continue")
        .help("Resume the most recent session in this workspace"),
    Argument::flag("ephemeral")
        .long("ephemeral")
        .help("Keep the session in memory only; nothing is saved"),
    Argument::value("home", "HOME", Parser::Path)
        .long("home")
        .env("NANOCODE_HOME")
        .help("Directory for saved sessions, history and pasted images (defaults to ~/.nanocode)"),
    Argument::flag("no_reasoning_replay")
        .long("no-reasoning-replay")
        .help("Leave earlier reasoning out of every request to a custom model (Codex reasoning items, Claude thinking blocks)"),
    Argument::value("tool_output_token_limit", "TOKENS", Parser::U64)
        .long("tool-output-token-limit")
        .help("Codex harness: cut each tool output of a custom model to this many tokens (4 bytes each), head and tail kept, as Codex CLI's tool_output_token_limit does (defaults to 2500, Codex CLI's 10,000 bytes)"),
    Argument::flag("lean_tool_arguments")
        .long("lean-tool-arguments")
        .help("Codex harness: offer a custom model exec_command with only cmd, workdir and yield_time_ms and write_stdin without max_output_tokens, so it emits no default arguments; off unless set"),
    Argument::flag("no_mouse")
        .long("no-mouse")
        .help("Leave mouse capture off so the terminal keeps native text selection"),
    Argument::flag("no_alt_screen")
        .long("no-alt-screen")
        .env("NANOCODE_NO_ALT_SCREEN")
        .help("Draw on the main screen so transcript lines that scroll off the top stay in the terminal's scrollback, for tmux copy mode and terminal search"),
    Argument::value("codex_orchestration", "MODE", Parser::Choice(&CodexOrchestrationArg::CHOICES))
        .long("codex-orchestration")
        .env("NANOCODE_CODEX_ORCHESTRATION")
        .help("How Codex models call tools: code-mode (the default, as Codex CLI does) or direct"),
    Argument::flag("no_codesign")
        .long("no-codesign")
        .env("NANOCODE_NO_CODESIGN")
        .help("Send the stock Codex and Claude Code requests: leave out nanocode's per-model prompt and tool tuning, headless additions, nudges and finish checks"),
    Argument::flag("no_subagents")
        .long("no-subagents")
        .help("Disable subagent tools"),
    Argument::flag("subagents")
        .long("subagents")
        .conflicts(&["no_subagents"])
        .help("Offer subagent tools to models that get the harness tools directly too (off for them by default)"),
    Argument::flag("lenient_patches")
        .long("lenient-patches")
        .env("NANOCODE_LENIENT_PATCHES")
        .help("Codex harness: apply_patch also matches hunks out of file order and lines that differ only in whitespace runs, and accepts a deleted file added again; Codex CLI rejects these (off by default)"),
    Argument::value("min_wait_ms", "MS", Parser::U64)
        .long("min-wait-ms")
        .env("NANOCODE_MIN_WAIT_MS")
        .help("Codex harness: exec_command and empty write_stdin polls wait up to this long for the process to exit before they return, at least their requested wait; Codex CLI caps exec_command at 30000 ms (off by default)"),
    Argument::value("time_limit", "SECONDS", Parser::U64)
        .long("time-limit")
        .env("NANOCODE_TIME_LIMIT")
        .help("Codex harness: exec_command, write_stdin and job results report the seconds left of this wall-clock limit, counted from the start of the run; Codex CLI reports none (off by default)"),
]);

const ATTEMPTS: Group = Group::named(
    "AttemptsArgs",
    &[
        Argument::value("attempts", "N", Parser::U64)
            .long("attempts")
            .help(
                "Run the prompt as N independent attempts at once, each in its own copy of the workspace in a directory beside it, then a verifier turn that checks the attempts and picks one, whose changes are applied to the workspace",
            ),
        Argument::value("attempt_timeout", "SECONDS", Parser::U64)
            .long("attempt-timeout")
            .requires("attempts")
            .help("Stop each attempt, its check command and the verifier after this many seconds; a stopped attempt's copy stays a candidate for the verifier"),
        Argument::value("attempt_pick", "PICK", Parser::Choice(&AttemptPickArg::CHOICES))
            .long("attempt-pick")
            .requires("attempts")
            .help("How the attempt whose changes are applied is picked (default: verifier)"),
    ],
);

const ESCALATION: Group = Group::named(
    "EscalationArgs",
    &[
        Argument::value("escalate_model", "MODEL", Parser::Text)
            .long("escalate-model")
            .requires("escalate_after")
            .conflicts(&["attempts"])
            .help("Continue the prompt on MODEL once the session model makes --escalate-after tool calls in a row that write no file"),
        Argument::value("escalate_after", "N", Parser::U64)
            .long("escalate-after")
            .requires("escalate_model")
            .help("Tool calls in a row without a file write that switch the prompt to --escalate-model"),
    ],
);

const GATEWAY: Group = Group::named(
    "GatewayArgs",
    &[
        Argument::value("gateway", "GATEWAY", Parser::Choice(&GatewayArg::CHOICES))
            .long("gateway")
            .env("NANOCODE_GATEWAY")
            .help(
                "Route Codex models (sol, astra, gpt-6.1-sol, gpt-6-astra, terra, luna) through a Responses gateway for this process, including /new, /model and resumed sessions; keys are read from the provider's environment variable and never saved; Claude models keep their own login, and models named tempo/<model> run on the Tempo gateway; restart to change",
            ),
        Argument::value("cloudflare_account", "ID", Parser::Text)
            .long("cloudflare-account")
            .env("CLOUDFLARE_ACCOUNT_ID")
            .help("Cloudflare account id for --gateway cloudflare or cloudflare-gateway"),
        Argument::value("cloudflare_gateway", "ID", Parser::Text)
            .long("cloudflare-gateway")
            .env("CLOUDFLARE_GATEWAY_ID")
            .help(
                "Cloudflare AI Gateway id; required for cloudflare-gateway, optional for cloudflare (account default gateway when unset)",
            ),
        Argument::value("gateway_base_url", "URL", Parser::Text)
            .long("gateway-base-url")
            .requires("gateway")
            .help("Override the gateway base URL, for example a Cloudflare custom domain"),
        Argument::value("tempo_currency", "TOKEN", Parser::Text)
            .long("tempo-currency")
            .env("NANOCODE_TEMPO_CURRENCY")
            .help(
                "Token to prefer paying the Tempo gateway in: mach (the default), ousd, usdc.e or a token address; when the gateway does not take it, it is paid in one it does, in a session of its own",
            ),
        Argument::value("tempo_fee_token", "TOKEN", Parser::Text)
            .long("tempo-fee-token")
            .env("NANOCODE_TEMPO_FEE_TOKEN")
            .help(
                "Token to pay the gas of Tempo gateway session opens and top-ups in, instead of the fee token its payment challenge names: usdc.e, usdt0 or a token address; MACH and OUSD cannot pay gas",
            ),
        Argument::value("tempo_session", "NAME", Parser::Text)
            .long("tempo-session")
            .env("NANOCODE_TEMPO_SESSION")
            .help(
                "Pay each Tempo service (the Tempo gateway's models and tools, Mercator and the services shell commands reach) from this named session instead of the shared one every process pays it from",
            ),
        Argument::flag("tempo_close_session")
            .long("tempo-close-session")
            .env("NANOCODE_TEMPO_CLOSE_SESSION")
            .help(
                "Close the sessions of the Tempo gateway, XGate and the services shell commands paid cooperatively on exit, which returns the unspent deposit at once; the default, so this flag only spells it out. A session another running process still pays from stays open",
            ),
        Argument::flag("tempo_keep_session")
            .long("tempo-keep-session")
            .env("NANOCODE_TEMPO_KEEP_SESSION")
            .conflicts(&["tempo_close_session"])
            .help(
                "Keep the Tempo sessions open on exit for the next run to reuse instead of closing them cooperatively, which leaves their unspent deposit locked until a later run closes them",
            ),
        Argument::value("tempo_deposit", "BASE_UNITS", Parser::U128)
            .long("tempo-deposit")
            .env("NANOCODE_TEMPO_DEPOSIT")
            .help(
                "Session deposit and top-up for the Tempo gateway's models and tools, in the token's base units (6 decimals), when it suggests no deposit of its own: 2000000 (2 MACH) unless set",
            ),
        Argument::value("tempo_tool_deposit", "BASE_UNITS", Parser::U128)
            .long("tempo-tool-deposit")
            .env("NANOCODE_TEMPO_TOOL_DEPOSIT")
            .help(
                "Session deposit and top-up, in base units, for the Tempo gateway's tools and the paid services shell commands reach, when a service suggests no deposit of its own (the Tempo gateway suggests 1 MACH): 100000 (0.1 MACH) unless set",
            ),
        Argument::flag("no_tempo_tools")
            .long("no-tempo-tools")
            .env("NANOCODE_NO_TEMPO_TOOLS")
            .help(
                "Leave out the paid tools of the Tempo gateway (key-value store, buckets, compute) and Mercator, and the local proxy through which shell commands pay Tempo's services (*.mpp.tempo.xyz), the Tempo gateway and Mercator; every session has them by default and pays from your Tempo ID account (/login tempo, /fund) when one charges. A session whose environment sets its own HTTP(S)_PROXY, ALL_PROXY or CA bundle keeps those and gets no proxy",
            ),
        Argument::repeated("identity_issuer", "URL", Parser::Text)
            .long("identity-issuer")
            .env("NANOCODE_IDENTITY_ISSUER")
            .help(
                "Identity issuer an MPP service may name when it asks for an email pass, repeatable or comma-separated: the address and code go only to these; https://identity.mpp.tempo.xyz unless set",
            ),
        Argument::value("identity_email", "ADDRESS", Parser::Text)
            .long("identity-email")
            .env("NANOCODE_IDENTITY_EMAIL")
            .help(
                "Email address to get an email pass for when an MPP service asks for one; without it the session asks (/pass <email>)",
            ),
        Argument::repeated("identity_attestation", "JWS", Parser::Text)
            .long("identity-attestation")
            .env("NANOCODE_IDENTITY_ATTESTATION")
            .help(
                "Email pass already obtained from an issuer, sent in Identity-Attestation to the origin it names until it expires, repeatable or comma-separated",
            ),
    ],
);

const GOOGLE: Group = Group::named(
    "GoogleArgs",
    &[
        Argument::value("google_auth", "METHOD", Parser::Choice(&GoogleAuthArg::CHOICES))
            .long("google-auth")
            .env("NANOCODE_GOOGLE_AUTH")
            .help(
                "How the antigravity harness reaches Gemini: auto (the default), antigravity (unsupported consumer subscription), google-ai-plan (your Google AI plan's quota), api-key, vertex, vertex-express or gateway",
            ),
        Argument::value("google_project", "PROJECT", Parser::Text)
            .long("google-project")
            .help(
                "Google Cloud project for Vertex AI; defaults to GOOGLE_CLOUD_PROJECT, then the credentials' quota or service account project, the metadata server's, the gcloud configuration's, then the project nanocode setup google saved or found by probing",
            ),
        Argument::value("google_location", "LOCATION", Parser::Text)
            .long("google-location")
            .help("Vertex AI location such as us-central1; defaults to GOOGLE_CLOUD_LOCATION, then global"),
    ],
);

const REMOTE: Group = Group::named(
    "RemoteArgs",
    &[
        Argument::value("runner_connect", "WS_URL", Parser::Text)
            .long("runner-connect")
            .conflicts(&["runner_host"])
            .help("Connect to a runner started with 'nanocode runner --listen'"),
        Argument::value("runner_host", "ADDR", Parser::SocketAddress)
            .long("runner-host")
            .help("Listen for a runner started with 'nanocode runner --connect'"),
        Argument::value("runner_token", "RUNNER_TOKEN", Parser::Text)
            .long("runner-token")
            .env("NANOCODE_RUNNER_TOKEN")
            .hide_env_values()
            .help("Shared secret authenticating the runner connection"),
        Argument::value("runner_name", "RUNNER_NAME", Parser::Text)
            .long("runner-name")
            .help(
                "Runner name; also the mount point /<name> in alongside mode. Defaults to runner, or to the name a Code Mode executor advertises",
            ),
        Argument::value("runner_workspace", "PATH", Parser::Path)
            .long("runner-workspace")
            .help("Override the physical workspace advertised by the runner"),
        Argument::value("runner_mode", "RUNNER_MODE", Parser::Choice(&RunnerModeArg::CHOICES))
            .long("runner-mode")
            .default("alongside")
            .help("Use the runner alongside local tools or instead of them"),
        Argument::value("runner_call_timeout_ms", "MS", Parser::U64)
            .long("runner-call-timeout-ms")
            .help("Hard deadline for each remote tool call, in milliseconds"),
        Argument::flag("tab")
            .long("tab")
            .conflicts(&["runner_connect", "runner_host"])
            .help(
                "Make a browser tab this session's hand: prints a nanocode.xyz/hand link that pairs the tab with this agent through the nanocode.xyz hand relay, and waits for it",
            ),
    ],
);

const HAND: Group = Group::named(
    "HandArgs",
    &[
        Argument::positional("url", "URL", Parser::Text)
            .required_unless("listen")
            .conflicts(&["listen"])
            .help(
                "Brain endpoint to dial, such as wss://<worker>/sessions/<name>/hands; the hand reconnects until the brain disconnects it",
            ),
        Argument::value("listen", "ADDR", Parser::SocketAddress)
            .long("listen")
            .help("Listen on this loopback address for a brain to dial instead"),
        Argument::value("token", "TOKEN", Parser::Text)
            .long("token")
            .env("NANOCODE_RUNNER_TOKEN")
            .hide_env_values()
            .required()
            .help("Shared secret presented to or required from the brain"),
        Argument::value("name", "NAME", Parser::Text)
            .long("name")
            .help("Hand name (defaults to this machine's host name)"),
        Argument::value("directory", "DIRECTORY", Parser::Path)
            .short('C')
            .long("cd")
            .help("Starting directory (defaults to the current directory)"),
        Argument::flag("cua")
            .long("cua")
            .help("Also serve computer use from the installed provider"),
        Argument::value("cell_yield_ms", "MS", Parser::U64)
            .long("cell-yield-ms")
            .help("How long a cell runs before it yields when the brain's call names no yield_time_ms (defaults to 10000). A brain whose host set a cell yield, or that has an operation deadline, names one in every call, so this reaches only a brain with neither"),
        Argument::flag("own_processes")
            .long("own-processes")
            .help("Run every command in a process of its own, never in the hand's: one that exhausts memory then ends alone"),
        Argument::value("pricing", "FILE", Parser::Path)
            .long("pricing")
            .help(
                "Charge for operations by the rules in this JSON file, matched first to last: {\"payee\": \"0x…\", \"describe\": \"…\", \"currency\": \"OUSD\" (default) or \"USDC.e\", \"rules\": [{\"paths\": [\"data/**\"], \"ops\": [\"read\"], \"usd\": 0.01}]}",
            ),
        Argument::flag("tools_only")
            .long("tools-only")
            .help("Run no scripts here: agents call this hand's tools one at a time, so --pricing sees every file and command"),
    ],
);

const SESSIONS: Group = Group::named(
    "SessionsArgs",
    &[
        Argument::value("home", "HOME", Parser::Path)
            .long("home")
            .env("NANOCODE_HOME")
            .help("Session store directory (defaults to ~/.nanocode)"),
        Argument::flag("all")
            .long("all")
            .help("Include sessions from every workspace"),
        Argument::value("limit", "N", Parser::U64)
            .long("limit")
            .help("List at most N sessions, newest first (100 unless set)"),
        Argument::positional("session", "SESSION", Parser::Text)
            .help("Print this session's user and assistant messages instead of listing sessions"),
    ],
);

#[cfg(unix)]
const CUA: arguments::Command = arguments::Command::new("cua")
    .about("Set up computer use: cua-driver for native apps and the nanocode browser extension for background tab groups")
    .subcommand_required()
    .subcommands(&[
        arguments::Command::new("install")
            .about(
                "Ask macOS for the permissions of nanocode's built-in cua-driver (elsewhere install cua-driver) and install the nanocode extension's native host in each Chromium browser",
            )
            .groups(&[Group::named(
                "Install",
                &[
                    Argument::repeated("browser", "BROWSER", Parser::Text)
                        .long("browser")
                        .help(
                            "Browser name (Chrome, Edge, Brave, ...) or an absolute Chromium user data directory; repeat for several (defaults to every one found)",
                        ),
                    Argument::flag("skip_driver")
                        .long("skip-driver")
                        .help("Leave cua-driver and its permissions as they are"),
                ],
            )]),
        arguments::Command::new("uninstall")
            .about("Remove the nanocode extension's native host")
            .groups(&[Group::named(
                "Uninstall",
                &[Argument::repeated("browser", "BROWSER", Parser::Text)
                    .long("browser")
                    .help("Browser name or user data directory (defaults to every one found)")],
            )]),
        arguments::Command::new("status").about("Show what computer use finds on this machine"),
        #[cfg(target_os = "macos")]
        arguments::Command::new("driver-mcp").hidden(),
        arguments::Command::new("browser-host")
            .hidden()
            .groups(&[Group::named("BrowserHost", &[Argument::trailing("args", "ARGS")])]),
    ]);

const LOGIN_GOOGLE: Group = Group::named(
    "LoginGoogle",
    &[Argument::flag("no_browser")
        .long("no-browser")
        .help("Print the subscription sign-in link without opening a browser, then immediately prompt for the authorization code or full callback URL")],
);

const LOGIN: arguments::Command = arguments::Command::new("login")
    .about("Sign in to a model provider")
    .subcommand_required()
    .subcommands(&[
        arguments::Command::new("google")
            .aliases(&[Alias::visible("gemini")])
            .about("Sign in to your Antigravity subscription with Google's built-in OAuth client; explicit Google API key, gateway or Vertex configuration is preserved")
            .groups(&[GOOGLE, LOGIN_GOOGLE]),
        arguments::Command::new("antigravity")
            .about("Sign in to your Antigravity subscription without a client key or billing project; third-party use can restrict account access")
            .groups(&[LOGIN_GOOGLE]),
        arguments::Command::new("google-ai-plan")
            .about("Sign in to your Google AI plan with a Google-approved OAuth client from NANOCODE_GOOGLE_AI_PLAN_CLIENT_ID and NANOCODE_GOOGLE_AI_PLAN_CLIENT_SECRET; Gemini then runs on the plan's quota")
            .groups(&[LOGIN_GOOGLE]),
        arguments::Command::new("vertex")
            .about("Set up Google Cloud Application Default Credentials and a Vertex AI project")
            .groups(&[GOOGLE]),
    ]);

const SETUP: arguments::Command = arguments::Command::new("setup")
    .about("Set up a model provider's credentials")
    .subcommand_required()
    .subcommands(&[arguments::Command::new("google")
        .about(
            "Set up Gemini through Vertex AI using gcloud and a billing project, or explicitly opt in to unsupported consumer subscription login with --google-auth antigravity (third-party use can restrict your Antigravity or Gemini CLI access)",
        )
        .groups(&[
            GOOGLE,
            Group::named(
                "SetupGoogle",
                &[
                    Argument::value("setup_model", "MODEL", Parser::Text)
                        .long("model")
                        .help("Model to probe with (defaults to gemini-4-neon)"),
                    Argument::flag("no_browser")
                        .long("no-browser")
                        .conflicts(&["check"])
                        .help("With --google-auth antigravity, print the sign-in link and immediately prompt for the authorization code or full callback URL instead of opening a browser"),
                    Argument::flag("check").long("check").help(
                        "Print the resolved auth method, project, location and model, and probe them: one minimal generation for antigravity (uses subscription quota), otherwise countTokens; never enables billing or services",
                    ),
                ],
            ),
        ])]);

const DEFAULT: arguments::Command = arguments::Command::new("default")
    .aliases(&[Alias::visible("defaults")])
    .about("Show or save the harness, model, thinking and tier new sessions start with")
    .long_about(
        "Show or save the harness, model, thinking and tier new sessions start with. Without words, print them and where each comes from. Words in any order set them: a harness (codex, claude, antigravity, or openai, anthropic, google), a thinking level (none, low, medium, high, xhigh, max), a tier (standard, fast, ultrafast) and a model id or alias, such as 'nc default claude opus-5.5 high fast'. 'nc default model|harness|thinking|tier VALUE' sets one, 'nc default unset KEY' clears one and 'nc default reset' clears them all. --model, --harness, --thinking, --tier and NANOCODE_MODEL override them for one run.",
    )
    .groups(&[Group::named(
        "Default",
        &[Argument::trailing("words", "WORDS").help("Harness, model, thinking and tier, in any order; or model|harness|thinking|tier VALUE, unset KEY, reset")],
    )]);

pub static COMMAND: arguments::Command = arguments::Command::new("nanocode")
    .version(env!("CARGO_PKG_VERSION"))
    .about("Interactive coding agent for Codex and Claude")
    .long_about(
        "Interactive coding agent for Codex and Claude. Run without a subcommand to open the terminal interface; 'nc' is an alias of 'nanocode'.",
    )
    .groups(&[SESSION, GATEWAY, GOOGLE, REMOTE, ObservabilityOutputArgs::ARGUMENTS])
    .subcommands(&[
        arguments::Command::new("hand")
            .aliases(&[Alias::visible("runner")])
            .about("Make this machine a hand that runs a nanocode agent's exec cells: dial the brain's URL, or listen for the brain")
            .groups(&[HAND]),
        arguments::Command::new("sessions")
            .about("List saved sessions (current workspace unless --all)")
            .groups(&[SESSIONS]),
        arguments::Command::new("exec")
            .about(
                "Run one prompt without the terminal interface, streaming the reply to stdout and reasoning summaries and tool calls to stderr",
            )
            .groups(&[SESSION, ATTEMPTS, ESCALATION, GATEWAY, GOOGLE, REMOTE]),
        arguments::Command::new("models").about("List models per harness with thinking levels and speed tiers"),
        arguments::Command::new("resume")
            .about("Resume a saved session; without an id, pick one interactively")
            .groups(&[Group::named(
                "Resume",
                &[Argument::positional("id", "ID", Parser::Text).help("Session id to resume")],
            )]),
        #[cfg(unix)]
        CUA,
        SETUP,
        LOGIN,
        DEFAULT,
    ]);

impl Cli {
    pub fn parse() -> Self {
        Self::from_matches(&COMMAND.parse())
    }

    pub fn from_matches(matches: &Matches) -> Self {
        Self {
            command: matches
                .subcommand()
                .map(|(name, matches)| Command::from_matches(name, matches)),
            session: SessionArgs::from_matches(matches),
            observability: ObservabilityOutputArgs::from_matches(matches),
        }
    }
}

impl Command {
    fn from_matches(name: &str, matches: &Matches) -> Self {
        match name {
            "hand" => Self::Hand(HandArgs::from_matches(matches)),
            "sessions" => Self::Sessions(SessionsArgs::from_matches(matches)),
            "exec" => Self::Exec(SessionArgs::from_matches(matches)),
            "models" => Self::Models,
            "resume" => Self::Resume {
                id: matches.text("id"),
            },
            #[cfg(unix)]
            "cua" => Self::Cua(CuaArgs::from_matches(matches)),
            "setup" => Self::Setup(SetupArgs::from_matches(matches)),
            "login" => Self::Login(LoginArgs::from_matches(matches)),
            "default" => Self::Default {
                words: matches.texts("words"),
            },
            other => unreachable!("{other} is not a nanocode subcommand"),
        }
    }
}

#[cfg(unix)]
impl CuaArgs {
    fn from_matches(matches: &Matches) -> Self {
        let (name, matches) = matches.subcommand().expect("cua requires a subcommand");
        let command = match name {
            "install" => CuaCommand::Install {
                browser: matches.texts("browser"),
                skip_driver: matches.flag("skip_driver"),
            },
            "uninstall" => CuaCommand::Uninstall {
                browser: matches.texts("browser"),
            },
            "status" => CuaCommand::Status,
            #[cfg(target_os = "macos")]
            "driver-mcp" => CuaCommand::DriverMcp,
            "browser-host" => CuaCommand::BrowserHost {
                args: matches.texts("args"),
            },
            other => unreachable!("{other} is not a cua subcommand"),
        };
        Self { command }
    }
}

#[derive(Clone, Debug)]
pub struct SessionArgs {
    pub prompt: Option<String>,
    pub attempts: Option<u64>,
    pub attempt_timeout: Option<u64>,
    pub escalate_after: Option<u64>,
    pub escalate_model: Option<String>,
    pub attempt_pick: Option<AttemptPickArg>,
    pub model: Option<String>,
    pub harness: Option<HarnessArg>,
    pub thinking: Option<String>,
    pub tier: Option<String>,
    pub context_window: Option<u64>,
    pub max_output_tokens: Option<u64>,
    pub compact_instructions: bool,
    pub working_state_budget: Option<u64>,
    pub working_state_retain: Option<u64>,
    pub hedge_floor_ms: Option<u64>,
    pub hedge_cap_percent: Option<u64>,
    pub hedge_window: Option<u64>,
    pub cyber_access_program: Option<CyberAccessProgramArg>,
    pub workspace: Option<PathBuf>,
    pub resume: Option<String>,
    pub reload_state: Option<PathBuf>,
    pub continue_last: bool,
    pub ephemeral: bool,
    pub home: Option<PathBuf>,
    pub no_mouse: bool,
    pub no_alt_screen: bool,
    pub no_reasoning_replay: bool,
    pub tool_output_token_limit: Option<u64>,
    pub lean_tool_arguments: bool,
    pub codex_orchestration: Option<CodexOrchestrationArg>,
    pub no_codesign: bool,
    pub no_subagents: bool,
    pub subagents: bool,
    pub lenient_patches: bool,
    pub min_wait_ms: Option<u64>,
    pub time_limit: Option<u64>,
    pub gateway: GatewayArgs,
    pub google: GoogleArgs,
    pub remote: RemoteArgs,
}

#[derive(Clone, Debug, Default)]
pub struct GoogleArgs {
    pub auth: Option<GoogleAuthArg>,
    pub project: Option<String>,
    pub location: Option<String>,
}

impl GoogleArgs {
    fn from_matches(matches: &Matches) -> Self {
        Self {
            auth: matches
                .choice("google_auth")
                .map(|index| GoogleAuthArg::ALL[index]),
            project: matches.text("google_project"),
            location: matches.text("google_location"),
        }
    }

    pub(crate) fn or(self, root: Self) -> Self {
        Self {
            auth: self.auth.or(root.auth),
            project: self.project.or(root.project),
            location: self.location.or(root.location),
        }
    }

    pub async fn resolved_config(&self) -> Result<nanocode::antigravity::GoogleConfig, String> {
        let mut config = self.config();
        let lookup = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        if config.method.is_some()
            || config.project.is_some()
            || config.location.is_some()
            || [
                "AGY_LLM_GATEWAY_URL",
                "GEMINI_API_KEY",
                "GOOGLE_API_KEY",
                "GOOGLE_CLOUD_PROJECT",
                "GOOGLE_CLOUD_LOCATION",
                "GOOGLE_APPLICATION_CREDENTIALS",
                "GOOGLE_OAUTH_ACCESS_TOKEN",
            ]
            .iter()
            .any(|name| lookup(name).is_some())
            || lookup("GOOGLE_GENAI_USE_VERTEXAI").is_some_and(|value| {
                matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "yes")
            })
        {
            return Ok(config);
        }
        let plan = nanocode::antigravity::PlanStore::locate(None, &lookup)?
            .path()
            .to_owned();
        match nanocode_platform::spawn_blocking(move || std::fs::symlink_metadata(plan))
            .await
            .map_err(|error| format!("could not check the saved Google AI plan sign-in: {error}"))?
        {
            Ok(_) => {
                config.method = Some(nanocode::antigravity::AuthMethod::GoogleAiPlan);
                return Ok(config);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "could not check the saved Google AI plan sign-in: {error}"
                ));
            }
        }
        let path = nanocode::antigravity::SubscriptionStore::locate(None, &lookup)?
            .path()
            .to_owned();
        match nanocode_platform::spawn_blocking(move || std::fs::symlink_metadata(path))
            .await
            .map_err(|error| format!("could not check saved Antigravity subscription: {error}"))?
        {
            Ok(_) => config.method = Some(nanocode::antigravity::AuthMethod::Antigravity),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "could not check saved Antigravity subscription: {error}"
                ));
            }
        }
        Ok(config)
    }

    pub fn config(&self) -> nanocode::antigravity::GoogleConfig {
        nanocode::antigravity::GoogleConfig {
            method: self.auth.and_then(GoogleAuthArg::method),
            project: self.project.clone(),
            location: self.location.clone(),
            state: None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct GatewayArgs {
    pub gateway: Option<GatewayArg>,
    pub cloudflare_account: Option<String>,
    pub cloudflare_gateway: Option<String>,
    pub gateway_base_url: Option<String>,
    pub tempo_currency: Option<String>,
    pub tempo_fee_token: Option<String>,
    pub tempo_session: Option<String>,
    pub tempo_close_session: bool,
    pub tempo_keep_session: bool,
    pub tempo_deposit: Option<u128>,
    pub tempo_tool_deposit: Option<u128>,
    pub no_tempo_tools: bool,
    pub identity_issuer: Vec<String>,
    pub identity_email: Option<String>,
    pub identity_attestation: Vec<String>,
}

impl SessionArgs {
    fn from_matches(matches: &Matches) -> Self {
        Self {
            prompt: matches.text("prompt"),
            attempts: matches.u64("attempts"),
            attempt_timeout: matches.u64("attempt_timeout"),
            escalate_after: matches.u64("escalate_after"),
            escalate_model: matches.text("escalate_model"),
            attempt_pick: matches
                .choice("attempt_pick")
                .map(|index| AttemptPickArg::ALL[index]),
            model: matches.text("model"),
            harness: matches
                .choice("harness")
                .map(|index| HarnessArg::ALL[index]),
            thinking: matches.text("thinking"),
            tier: matches.text("tier"),
            context_window: matches.u64("context_window"),
            max_output_tokens: matches.u64("max_output_tokens"),
            compact_instructions: matches.flag("compact_instructions"),
            working_state_budget: matches.u64("working_state_budget"),
            working_state_retain: matches.u64("working_state_retain"),
            hedge_floor_ms: matches.u64("hedge_floor_ms"),
            hedge_cap_percent: matches.u64("hedge_cap_percent"),
            hedge_window: matches.u64("hedge_window"),
            cyber_access_program: matches
                .choice("cyber_access_program")
                .map(|index| CyberAccessProgramArg::ALL[index]),
            workspace: matches.path("workspace"),
            resume: matches.text("resume"),
            reload_state: matches.path("reload_state"),
            continue_last: matches.flag("continue_last"),
            ephemeral: matches.flag("ephemeral"),
            home: matches.path("home"),
            no_mouse: matches.flag("no_mouse"),
            no_alt_screen: matches.flag("no_alt_screen"),
            no_reasoning_replay: matches.flag("no_reasoning_replay"),
            tool_output_token_limit: matches.u64("tool_output_token_limit"),
            lean_tool_arguments: matches.flag("lean_tool_arguments"),
            codex_orchestration: matches
                .choice("codex_orchestration")
                .map(|index| CodexOrchestrationArg::ALL[index]),
            no_codesign: matches.flag("no_codesign"),
            no_subagents: matches.flag("no_subagents"),
            subagents: matches.flag("subagents"),
            lenient_patches: matches.flag("lenient_patches"),
            min_wait_ms: matches.u64("min_wait_ms"),
            time_limit: matches.u64("time_limit"),
            gateway: GatewayArgs::from_matches(matches),
            google: GoogleArgs::from_matches(matches),
            remote: RemoteArgs::from_matches(matches),
        }
    }

    pub fn or(self, root: Self) -> Self {
        Self {
            prompt: self.prompt.or(root.prompt),
            attempts: self.attempts.or(root.attempts),
            attempt_timeout: self.attempt_timeout.or(root.attempt_timeout),
            escalate_after: self.escalate_after.or(root.escalate_after),
            escalate_model: self.escalate_model.or(root.escalate_model),
            attempt_pick: self.attempt_pick.or(root.attempt_pick),
            model: self.model.or(root.model),
            harness: self.harness.or(root.harness),
            thinking: self.thinking.or(root.thinking),
            tier: self.tier.or(root.tier),
            context_window: self.context_window.or(root.context_window),
            max_output_tokens: self.max_output_tokens.or(root.max_output_tokens),
            compact_instructions: self.compact_instructions || root.compact_instructions,
            working_state_budget: self.working_state_budget.or(root.working_state_budget),
            working_state_retain: self.working_state_retain.or(root.working_state_retain),
            hedge_floor_ms: self.hedge_floor_ms.or(root.hedge_floor_ms),
            hedge_cap_percent: self.hedge_cap_percent.or(root.hedge_cap_percent),
            hedge_window: self.hedge_window.or(root.hedge_window),
            cyber_access_program: self.cyber_access_program.or(root.cyber_access_program),
            workspace: self.workspace.or(root.workspace),
            resume: self.resume.or(root.resume),
            reload_state: self.reload_state.or(root.reload_state),
            continue_last: self.continue_last || root.continue_last,
            ephemeral: self.ephemeral || root.ephemeral,
            home: self.home.or(root.home),
            no_mouse: self.no_mouse || root.no_mouse,
            no_alt_screen: self.no_alt_screen || root.no_alt_screen,
            no_reasoning_replay: self.no_reasoning_replay || root.no_reasoning_replay,
            tool_output_token_limit: self
                .tool_output_token_limit
                .or(root.tool_output_token_limit),
            lean_tool_arguments: self.lean_tool_arguments || root.lean_tool_arguments,
            codex_orchestration: self.codex_orchestration.or(root.codex_orchestration),
            no_codesign: self.no_codesign || root.no_codesign,
            no_subagents: self.no_subagents || root.no_subagents,
            subagents: self.subagents || root.subagents,
            lenient_patches: self.lenient_patches || root.lenient_patches,
            min_wait_ms: self.min_wait_ms.or(root.min_wait_ms),
            time_limit: self.time_limit.or(root.time_limit),
            gateway: GatewayArgs {
                gateway: self.gateway.gateway.or(root.gateway.gateway),
                cloudflare_account: self
                    .gateway
                    .cloudflare_account
                    .or(root.gateway.cloudflare_account),
                cloudflare_gateway: self
                    .gateway
                    .cloudflare_gateway
                    .or(root.gateway.cloudflare_gateway),
                gateway_base_url: self
                    .gateway
                    .gateway_base_url
                    .or(root.gateway.gateway_base_url),
                tempo_currency: self.gateway.tempo_currency.or(root.gateway.tempo_currency),
                tempo_fee_token: self
                    .gateway
                    .tempo_fee_token
                    .or(root.gateway.tempo_fee_token),
                tempo_session: self.gateway.tempo_session.or(root.gateway.tempo_session),
                tempo_close_session: self.gateway.tempo_close_session
                    || root.gateway.tempo_close_session,
                tempo_keep_session: self.gateway.tempo_keep_session
                    || root.gateway.tempo_keep_session,
                tempo_deposit: self.gateway.tempo_deposit.or(root.gateway.tempo_deposit),
                tempo_tool_deposit: self
                    .gateway
                    .tempo_tool_deposit
                    .or(root.gateway.tempo_tool_deposit),
                no_tempo_tools: self.gateway.no_tempo_tools || root.gateway.no_tempo_tools,
                identity_issuer: match self.gateway.identity_issuer.is_empty() {
                    true => root.gateway.identity_issuer,
                    false => self.gateway.identity_issuer,
                },
                identity_email: self.gateway.identity_email.or(root.gateway.identity_email),
                identity_attestation: match self.gateway.identity_attestation.is_empty() {
                    true => root.gateway.identity_attestation,
                    false => self.gateway.identity_attestation,
                },
            },
            google: self.google.or(root.google),
            remote: RemoteArgs {
                runner_connect: self.remote.runner_connect.or(root.remote.runner_connect),
                runner_host: self.remote.runner_host.or(root.remote.runner_host),
                runner_token: self.remote.runner_token.or(root.remote.runner_token),
                runner_name: self.remote.runner_name.or(root.remote.runner_name),
                runner_workspace: self
                    .remote
                    .runner_workspace
                    .or(root.remote.runner_workspace),
                runner_call_timeout_ms: self
                    .remote
                    .runner_call_timeout_ms
                    .or(root.remote.runner_call_timeout_ms),
                tab: self.remote.tab || root.remote.tab,
                ..self.remote
            },
        }
    }
}

impl GatewayArgs {
    fn from_matches(matches: &Matches) -> Self {
        Self {
            gateway: matches
                .choice("gateway")
                .map(|index| GatewayArg::ALL[index]),
            cloudflare_account: matches.text("cloudflare_account"),
            cloudflare_gateway: matches.text("cloudflare_gateway"),
            gateway_base_url: matches.text("gateway_base_url"),
            tempo_currency: matches.text("tempo_currency"),
            tempo_fee_token: matches.text("tempo_fee_token"),
            tempo_session: matches.text("tempo_session"),
            tempo_close_session: matches.flag("tempo_close_session"),
            tempo_keep_session: matches.flag("tempo_keep_session"),
            tempo_deposit: matches.u128("tempo_deposit"),
            tempo_tool_deposit: matches.u128("tempo_tool_deposit"),
            no_tempo_tools: matches.flag("no_tempo_tools"),
            identity_issuer: listed(matches, "identity_issuer"),
            identity_email: matches.text("identity_email"),
            identity_attestation: listed(matches, "identity_attestation"),
        }
    }
}

fn listed(matches: &Matches, id: &str) -> Vec<String> {
    matches
        .texts(id)
        .iter()
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

#[derive(Clone, Debug, Default)]
pub struct RemoteArgs {
    pub runner_connect: Option<String>,
    pub runner_host: Option<SocketAddr>,
    pub runner_token: Option<String>,
    pub runner_name: Option<String>,
    pub runner_workspace: Option<PathBuf>,
    pub runner_mode: RunnerModeArg,
    pub runner_call_timeout_ms: Option<u64>,
    pub tab: bool,
}

impl RemoteArgs {
    fn from_matches(matches: &Matches) -> Self {
        Self {
            runner_connect: matches.text("runner_connect"),
            runner_host: matches.address("runner_host"),
            runner_token: matches.text("runner_token"),
            runner_name: matches.text("runner_name"),
            runner_workspace: matches.path("runner_workspace"),
            runner_mode: RunnerModeArg::ALL[matches
                .choice("runner_mode")
                .expect("runner_mode has a default")],
            runner_call_timeout_ms: matches.u64("runner_call_timeout_ms"),
            tab: matches.flag("tab"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct HandArgs {
    pub url: Option<String>,
    pub listen: Option<SocketAddr>,
    pub token: String,
    pub name: Option<String>,
    pub directory: Option<PathBuf>,
    pub cua: bool,
    pub cell_yield_ms: Option<u64>,
    pub own_processes: bool,
    pub pricing: Option<PathBuf>,
    pub tools_only: bool,
}

impl HandArgs {
    fn from_matches(matches: &Matches) -> Self {
        Self {
            url: matches.text("url"),
            listen: matches.address("listen"),
            token: matches.text("token").expect("token is required"),
            name: matches.text("name"),
            directory: matches.path("directory"),
            cua: matches.flag("cua"),
            cell_yield_ms: matches.u64("cell_yield_ms"),
            own_processes: matches.flag("own_processes"),
            pricing: matches.path("pricing"),
            tools_only: matches.flag("tools_only"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct SessionsArgs {
    pub home: Option<PathBuf>,
    pub all: bool,
    pub limit: Option<u64>,
    pub session: Option<String>,
}

impl SessionsArgs {
    fn from_matches(matches: &Matches) -> Self {
        Self {
            home: matches.path("home"),
            all: matches.flag("all"),
            limit: matches.u64("limit"),
            session: matches.text("session"),
        }
    }
}
