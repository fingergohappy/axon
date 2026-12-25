use super::*;
use axon_proto::v1::QuotaWindow;

fn parse(screen: &str, provider: &str) -> Snapshot {
    parse_from_screen(screen, provider, ParseOptions::default()).unwrap()
}

#[test]
fn agy_windows_and_summary() {
    let snapshot = parse(
        "● Gemini │ ctx ███░ 32% (330k/1M) │ 5h ███ 97% (2h33m) │ week ██░ 68% (5d15h)",
        "agy",
    );
    assert_eq!(snapshot.context_used_pct, Some(32));
    assert_eq!(snapshot.context_tokens, "330k/1M");
    assert_eq!(format_quota_text(Some(&snapshot)), ("5h 97%".into(), 97));
    assert_eq!(
        format_quota_windows(Some(&snapshot)),
        [
            QuotaWindow {
                window: "5h".into(),
                remaining_pct: 97,
                reset_in: "2h33m".into()
            },
            QuotaWindow {
                window: "7d".into(),
                remaining_pct: 68,
                reset_in: "5d15h".into()
            },
        ]
    );
    let weekly = parse("Weekly 36% (used) /2d3h", "claude");
    assert_eq!(format_quota_text(Some(&weekly)), ("7d 64%".into(), 64));
    assert_eq!(format_quota_windows(Some(&weekly))[0].reset_in, "2d3h");
    assert_eq!(format_quota_text(None), (String::new(), 0));
    assert!(format_quota_windows(None).is_empty());
    assert!(format_quota_windows(Some(&Snapshot::default())).is_empty());
}

#[test]
fn control_sequences_and_color_offsets() {
    let screen = "\x1b]0;5h 99%\x07\x1b[?25l  项目 │ ctx 24% used │ \x1b[1;32m5h 12%\x1b[m │ 7d 20%\x1b]8;;foo\x1b\\";
    assert_eq!(
        strip_ansi(screen),
        "  项目 │ ctx 24% used │ 5h 12% │ 7d 20%"
    );
    assert_eq!(
        strip_ansi("\x1b[94m>\x1b[C\x1b[90mAuto mode\x1b[m"),
        "> Auto mode"
    );
    assert_eq!(strip_ansi("\x1b[3Cok"), "   ok");
    let s = parse(screen, "claude");
    assert_eq!(s.context_used_pct, Some(24));
    assert_eq!(s.five_hour.unwrap().remaining_pct, 88);
    assert_eq!(s.weekly.unwrap().remaining_pct, 80);
}

#[test]
fn sgr_foreground_and_bar_inference() {
    for (screen, expected) in [
        ("5h \x1b[31m82%", 18),
        ("5h \x1b[92m65%", 65),
        ("5h \x1b[33m12%", 12),
        ("5h \x1b[32m36%", 36),
        ("5h \u{9b}38;5;46m35%", 65),
        ("5h \x1b[38;2;235;62;46m77%", 23),
        ("5h \x1b[32m█░\x1b[39m 20%", 80),
        ("5h \x1b[31m█\x1b[93m 85%", 85),
        ("\x1b[48;2;32;32;32m5h 12%", 12),
        ("\x1b[91m5h 75% 剩余", 75),
        ("\x1b[91m5h 13% (1h) 已用", 87),
    ] {
        assert_eq!(
            parse(screen, "claude").five_hour.unwrap().remaining_pct,
            expected,
            "{screen:?}"
        );
    }
}

#[test]
fn context_and_window_defaults_and_hints() {
    let opts = ParseOptions {
        ctx_polarity: Some(Polarity::Remaining),
        quota_polarity: Some(Polarity::Used),
    };
    let hinted = parse_from_screen("Context 70% | 5h 10% | Weekly 8%", "pi", opts).unwrap();
    assert_eq!(hinted.context_used_pct, Some(30));
    assert_eq!(hinted.five_hour.unwrap().remaining_pct, 90);
    assert_eq!(hinted.weekly.unwrap().remaining_pct, 92);
    let agy = parse_from_screen("\x1b[32mctx 70% | 5h 10%", "agy", opts).unwrap();
    assert_eq!(agy.context_used_pct, Some(70));
    assert_eq!(agy.five_hour.unwrap().remaining_pct, 10);
    assert_eq!(parse("ctx 70%", "claude").context_used_pct, Some(30));
    assert_eq!(parse("ctx █░ 70%", "claude").context_used_pct, Some(70));
    assert_eq!(
        parse("Context 82% left", "codex").context_used_pct,
        Some(18)
    );
    assert_eq!(parse("ctx \x1b[91m12%", "codex").context_used_pct, Some(88));
    let mixed = parse("ctx 剩余 70% (10k/32k) · 5h used 80% · 7d 30% left", "agy");
    assert_eq!(mixed.context_used_pct, Some(30));
    assert_eq!(mixed.context_tokens, "10k/32k");
    assert_eq!(mixed.five_hour.unwrap().remaining_pct, 20);
    assert_eq!(mixed.weekly.unwrap().remaining_pct, 30);
}

#[test]
fn pi_context_and_quota_countdown_are_distinct() {
    let s = parse("CH 80% · 32.5%/1.0M (auto) · 5h 97%/45m (model)", "pi");
    assert_eq!(s.context_used_pct, Some(33));
    assert_eq!(s.context_tokens, "1.0M");
    assert_eq!(s.five_hour.unwrap().reset_in, "45m");
    assert_eq!(parse("CH 80% · 5h 97%/45m", "pi").context_used_pct, None);
    assert_eq!(parse("0%/128k", "pi").context_used_pct, Some(0));
    let reversed = parse("5h 97%/45M · 0.5%/256K", "pi");
    assert_eq!(reversed.context_used_pct, Some(1));
    assert_eq!(reversed.context_tokens, "256K");
    assert_eq!(reversed.five_hour.unwrap().reset_in, "45M");
    assert_eq!(parse("ctx 7%/1.0M", "pi").context_tokens, "1.0M");
}

#[test]
fn model_group_and_latest_metrics() {
    let screen =
        "● Claude Opus │ ctx 40%\r\nQuota: gemini-5h 90% │ 3p-5h 55% │ gemini-week 8% │ 3p_7d 71%";
    let s = parse(screen, "agy");
    assert_eq!(s.five_hour.unwrap().remaining_pct, 55);
    assert_eq!(s.weekly.unwrap().remaining_pct, 71);
    let s = parse(&screen.replace("Claude Opus", "Gemini"), "agy");
    assert_eq!(s.five_hour.unwrap().remaining_pct, 90);
    assert_eq!(s.weekly.unwrap().remaining_pct, 8);
    let newest = parse("ctx 12% 5h 3% 7d 1%\rctx 10% 5h 4%", "codex");
    assert_eq!(newest.context_used_pct, Some(10));
    assert_eq!(newest.five_hour.unwrap().remaining_pct, 4);
    assert_eq!(newest.weekly.unwrap().remaining_pct, 1);
}

#[test]
fn empty_invalid_and_stale_metrics() {
    for input in [
        "",
        "context 999% · 5h 101% · weekly 300%",
        "102.4%/10k",
        "ctx 9%\na\nb\nc\nd\ne\nf\ng\nh",
        "CH 80%",
    ] {
        assert!(
            parse_from_screen(input, "pi", Default::default()).is_none(),
            "{input}"
        );
    }
}

#[test]
fn classify_screen_activity() {
    use ScreenActivity::*;
    for (screen, expected) in [
        ("\x1b[31m⢿  Working...\x1b[m\n>", Working),
        ("✽ Thinking… (12s)\n❯", Working),
        ("• Working (12s • esc to interrupt)\n›", Working),
        ("Ctrl+C to stop", Working),
        ("⠋ Thinking...\n──────────────────", Working),
        ("✽ Thinking…\nDo you want to proceed?\n❯ 1. Yes", Waiting),
        ("Waiting for approval", Waiting),
        ("Awaiting your input", Waiting),
        ("› 1. Yes, proceed (y)\n  2. No (esc)", Waiting),
        ("Would you like to make the following edits?", Waiting),
        (
            "Do you want to make this edit to src/main.rs?\n❯ 1. Yes\n  2. Yes, allow all edits\n  3. No\n\nEsc to cancel",
            Waiting,
        ),
        (
            "Do you want to create src/new.rs?\n❯ 1. Yes\n  2. No\nEsc to cancel",
            Waiting,
        ),
        ("Unrecognized custom modal\nEsc to cancel", Waiting),
        ("Enter to confirm · Esc to cancel", Waiting),
        ("Allow execution? [y/N]", Waiting),
        (
            "[Request interrupted by user]\n────────────\n❯\n────────────\nctx 42%",
            Interrupted,
        ),
        ("✕ Request cancelled\n>", Interrupted),
        ("Interrupted\na\nb\nc\nd\n❯", Idle),
        ("Interrupted\n⠋ Thinking...", Working),
        ("Worked for 15s\n› Ask anything\nContext 82% left", Idle),
        (">\n● [02:41:19] server running", Idle),
        ("\x1b]0;esc to interrupt\x07\n❯", Idle),
        ("", Idle),
        (
            "      ▄▀▀▄        Antigravity CLI 1.6.4\n     ▀▀▀▀▀▀       Orchestrator (Neon)\n                  ~/code/mycode/axon",
            Working,
        ),
        (
            "      ▄▀▀▄        Antigravity CLI 1.6.4\n────────────────────\n> Auto mode: edits & safe commands\n────────────────────\nctx 0%",
            Idle,
        ),
        (
            "\x1b[6C\x1b[94;1mAntigravity CLI 1.6.4\x1b[m\n\x1b[90m────────────────────\x1b[m\n\x1b[94m>\x1b[C\x1b[90mAuto mode: edits & safe commands auto-approved\x1b[m\n\x1b[90m────────────────────\x1b[m\nctx 0%",
            Idle,
        ),
        ("Loading...", Working),
        ("Signing in...", Working),
        ("Initializing...", Working),
        ("Loading...\n❯", Idle),
        ("Claude Code finished\n❯", Idle),
        (
            "Welcome to the Antigravity CLI. You are currently not signed in.\n\n ⣷  Signing in...\nOrchestrator (Neon) │ ctx ░░░░░░░░ 0%",
            Working,
        ),
        (
            "You are currently not signed in\nPress Enter to sign in",
            Waiting,
        ),
        (
            "Do you trust the files in this folder?\n1. Yes, I trust this folder",
            Waiting,
        ),
    ] {
        assert_eq!(
            detect_screen_activity(screen, "claude"),
            expected,
            "{screen}"
        );
    }
}

#[test]
fn idle_prompt_separates_prose_from_approval_ui() {
    use ScreenActivity::*;
    let question = "Would you like to proceed with the refactor?";
    for prompt in ["❯", ">", "› Ask anything", "❯\u{a0}Try \"fix...\""] {
        let screen = format!("{question}\n────────────\n{prompt}\n────────────\nctx 42%");
        assert_eq!(detect_screen_activity(&screen, "claude"), Idle, "{prompt}");
    }
    for (screen, expected) in [
        ("Allow execution? [y/N]\n❯", Idle),
        ("Waiting for approval\n❯\nEnter to confirm", Waiting),
        ("Do you want to proceed?\n❯ 2. No", Waiting),
        ("Do you want to proceed?\n❯\u{a0}1. Yes", Waiting),
        ("Do you want to proceed?\n⠋ Thinking...\n❯", Working),
    ] {
        assert_eq!(
            detect_screen_activity(screen, "claude"),
            expected,
            "{screen}"
        );
    }
}

#[test]
fn detect_screen_activity_detail_distinguishes_spinner_only_from_strong_signals() {
    use ScreenActivity::*;
    use WorkingSignal::*;
    assert_eq!(
        detect_screen_activity_detail(
            "⡿ ✓ 6/• 未重启任何 axon daemon…\n────────────────────\n>\n────────────────────",
            "agy"
        ),
        (Working, Some(SpinnerOnly))
    );
    assert_eq!(
        detect_screen_activity_detail("⠋ Thinking...\n❯", "claude"),
        (Working, Some(SpinnerOnly))
    );
    assert_eq!(
        detect_screen_activity_detail("• Working (12s • esc to interrupt)\n›", "codex"),
        (Working, Some(Strong))
    );
    assert_eq!(
        detect_screen_activity_detail("Ctrl+C to stop\n>", "claude"),
        (Working, Some(Strong))
    );
    assert_eq!(
        detect_screen_activity_detail("Antigravity CLI 1.6.4\n~/code/mycode/axon", "agy"),
        (Working, Some(Strong))
    );
    assert_eq!(
        detect_screen_activity_detail("────────────────────\n>\n────────────────────", "agy"),
        (Idle, None)
    );
}

#[test]
fn prompt_does_not_skip_interruption_after_body_divider() {
    for prompt in ["❯", "────────────\n❯", "────────────\n❯\n────────────"]
    {
        let screen = format!("----------\n[Request interrupted by user]\n{prompt}");
        assert_eq!(
            detect_screen_activity(&screen, "claude"),
            ScreenActivity::Interrupted,
            "{prompt}"
        );
    }
}

#[test]
fn detect_uncommitted_input_distinguishes_drafts_from_placeholders_and_output() {
    for idle in [
        "",
        "❯",
        ">",
        "› ",
        "› \n[axon] dispatch=abc | hello",
        ">\n● [02:41:19] server running",
        "› Ask anything",
        "❯\u{a0}Try \"refactor auth\"",
        "────────────────────\n> Auto mode: edits & safe commands\n────────────────────\nctx 0%",
        "\x1b[94m>\x1b[C\x1b[90mAuto mode: edits & safe commands auto-approved\x1b[m\n────────────────────\nctx 0%",
        "\x1b[94m❯\x1b[m \x1b[7mT\x1b[27m\x1b[2mry \"fix tests\"\x1b[m",
        "› \x1b[2mAsk anything\x1b[m",
        "› \x1b[38;5;242mCustom gray placeholder\x1b[m",
        "› \x1b[38;2;120;120;120mRGB muted placeholder\x1b[m",
    ] {
        assert!(
            !has_uncommitted_input(idle, "claude"),
            "expected NO uncommitted input for: {idle:?}"
        );
    }

    for draft in [
        "❯ fix the auth bug",
        "› refactor",
        "\x1b[94m❯\x1b[m fix auth",
        "\x1b[94m❯\x1b[m hello\x1b[7m \x1b[27m",
        "────────────────────\n> half typed draft\n────────────────────\nctx 10%",
        "────────────────────\n❯\nsecond line of draft\n────────────────────\nctx 10%",
    ] {
        assert!(
            has_uncommitted_input(draft, "claude"),
            "expected uncommitted input for: {draft:?}"
        );
    }

    // #45: Realistic 20-line draft + bottom status bar (both with prompt visible and scrolled off).
    let body20: String = (1..=20)
        .map(|i| format!("  draft line {i}: explaining the refactor details"))
        .collect::<Vec<_>>()
        .join("\n");
    let status_bar = "────────────────────────────────────────\n  ~/code/mycode/axon | main | Opus 5.6 | ctx 48% | 5h 89%/1h21m\n  ⏵⏵ bypass permissions on (shift+tab to cycle)";
    let long_claude = format!(
        "────────────────────────────────────────\n❯ first line of long draft\n{body20}\n{status_bar}"
    );
    assert_eq!(
        inspect_input_box(&long_claude, "claude"),
        InputBoxState::Draft
    );
    assert!(has_uncommitted_input(&long_claude, "claude"));
    assert!(has_input_prompt(&long_claude, "claude"));

    let long_ascii = format!(
        "────────────────────────────────────────\n> first line of long draft\n{body20}\n{status_bar}"
    );
    assert_eq!(inspect_input_box(&long_ascii, "agy"), InputBoxState::Draft);
    assert!(has_uncommitted_input(&long_ascii, "agy"));

    // When the 20-line draft overflows a 24-row viewport and scrolls `❯` off the top,
    // missing prompt must NOT be treated as an empty input box.
    let scrolled_off = format!("{body20}\n{status_bar}");
    assert_eq!(
        inspect_input_box(&scrolled_off, "claude"),
        InputBoxState::PromptNotFound
    );
    assert!(has_uncommitted_input(&scrolled_off, "claude"));
    assert!(!has_input_prompt(&scrolled_off, "claude"));
}

#[test]
fn inspect_input_box_covers_all_five_providers() {
    let body20: String = (1..=20)
        .map(|i| format!("draft line {i}: multiline prompt text"))
        .collect::<Vec<_>>()
        .join("\n");

    // 1. Claude: empty, short draft, 20-line draft, missing prompt.
    let claude_footer =
        "────────────────────────────────────────\n  ~/code/axon | main | Opus 5.6 | ctx 12%";
    assert_eq!(
        inspect_input_box(
            &format!(
                "────────────────────────────────────────\n❯\u{a0}Try \"fix tests\"\n{claude_footer}"
            ),
            "Claude Code"
        ),
        InputBoxState::Empty
    );
    assert_eq!(
        inspect_input_box(
            &format!("────────────────────────────────────────\n❯ fix auth\n{claude_footer}"),
            "Claude Code"
        ),
        InputBoxState::Draft
    );
    assert_eq!(
        inspect_input_box(
            &format!(
                "────────────────────────────────────────\n❯ line 0\n{body20}\n{claude_footer}"
            ),
            "Claude Code"
        ),
        InputBoxState::Draft
    );
    assert_eq!(
        inspect_input_box(&format!("{body20}\n{claude_footer}"), "Claude Code"),
        InputBoxState::PromptNotFound
    );

    // 2. Codex: empty, short draft, 20-line draft, missing prompt.
    let codex_footer = "  gpt-5.4 high · 95% left · ~/code/axon";
    assert_eq!(
        inspect_input_box(&format!("› Ask anything\n{codex_footer}"), "Codex"),
        InputBoxState::Empty
    );
    assert_eq!(
        inspect_input_box(&format!("› explain gate.rs\n{codex_footer}"), "Codex"),
        InputBoxState::Draft
    );
    assert_eq!(
        inspect_input_box(&format!("› line 0\n{body20}\n{codex_footer}"), "Codex"),
        InputBoxState::Draft
    );
    assert_eq!(
        inspect_input_box(&format!("{body20}\n{codex_footer}"), "Codex"),
        InputBoxState::PromptNotFound
    );

    // 3. Agy: empty, short draft, 20-line draft, missing prompt.
    let agy_footer = "────────────────────────────────────────\n  ~/code/axon | ctx 14%";
    assert_eq!(
        inspect_input_box(
            &format!(
                "────────────────────────────────────────\n> Auto mode: edits & safe commands\n{agy_footer}"
            ),
            "agy"
        ),
        InputBoxState::Empty
    );
    assert_eq!(
        inspect_input_box(
            &format!("────────────────────────────────────────\n> check tests\n{agy_footer}"),
            "agy"
        ),
        InputBoxState::Draft
    );
    assert_eq!(
        inspect_input_box(
            &format!("────────────────────────────────────────\n> line 0\n{body20}\n{agy_footer}"),
            "agy"
        ),
        InputBoxState::Draft
    );
    assert_eq!(
        inspect_input_box(&format!("{body20}\n{agy_footer}"), "agy"),
        InputBoxState::PromptNotFound
    );

    // 4. Pi (real Pi 1.10.0 captures): empty (plain + ANSI cursor), short draft, 20-line pasted & typed, missing box.
    let pi_rule = "────────────────────────────────────────────────────────────────────────────────────────────────────";
    let pi_footer = "/tmp/demo\n$0.000 (sub) 0.0%/1.0M (auto)                                 (google-ai-ultra) gemini-4-neon • high\n🔌 MCP: 1 server enabled (1 disabled) /tmp/demo";
    let pi_empty_plain = format!("{pi_rule}\n\n{pi_rule}\n{pi_footer}");
    let pi_empty_ansi = format!(
        "\x1b[38;2;195;94;10m{pi_rule}\n\x1b[7m\x1b[39m \x1b[0m\n\x1b[38;2;195;94;10m{pi_rule}\n\x1b[39m{pi_footer}"
    );
    assert_eq!(
        inspect_input_box(&pi_empty_plain, "pi"),
        InputBoxState::Empty
    );
    assert_eq!(
        inspect_input_box(&pi_empty_ansi, "Pi"),
        InputBoxState::Empty
    );
    assert!(has_input_prompt(&pi_empty_ansi, "pi"));

    let pi_short_ansi = format!(
        "\x1b[38;2;195;94;10m{pi_rule}\n\x1b[39mdraft text not sent\x1b[7m \x1b[0m\n\x1b[38;2;195;94;10m{pi_rule}\n{pi_footer}"
    );
    assert_eq!(
        inspect_input_box(&pi_short_ansi, "Pi"),
        InputBoxState::Draft
    );
    assert!(has_input_prompt(&pi_short_ansi, "pi"));

    let pi_20_pasted =
        format!("{pi_rule}\ndraft text not sent[paste #1 +21 lines]\n{pi_rule}\n{pi_footer}");
    assert_eq!(inspect_input_box(&pi_20_pasted, "pi"), InputBoxState::Draft);

    let pi_20_typed = format!(
        "─── ↑ 11 more ──────────────────────────────────────────────────────────────────────────────────────\n{body20}\n{pi_rule}\n{pi_footer}"
    );
    assert_eq!(inspect_input_box(&pi_20_typed, "pi"), InputBoxState::Draft);

    let pi_missing_top = format!("{body20}\n{pi_rule}\n{pi_footer}");
    assert_eq!(
        inspect_input_box(&pi_missing_top, "pi"),
        InputBoxState::PromptNotFound
    );
    assert!(!has_input_prompt(&pi_missing_top, "pi"));

    // 5. OpenCode (real OpenCode 1.18.18 captures): empty (plain + ANSI with 48;2 bg), short draft (with 48;2 bg), 20-line pasted & typed, missing box.
    let oc_empty_plain = concat!(
        "             ┃\n",
        "             ┃  Ask anything... \"Fix broken tests\"\n",
        "             ┃\n",
        "             ┃  Build · GLM-5.3 OpenCode Go · high\n",
        "             ╹▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀\n",
        "             tab agents  ctrl+p commands\n",
        "  /tmp/demo                                                                      1.18.18\n",
    );
    let oc_empty_ansi = concat!(
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m                                                                          \x1b[48;2;10;10;10m\n",
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;128;128;128mAsk anything... \"What is the tech stack of this project?\"\x1b[38;2;255;255;255m\x1b[48;2;10;10;10m\n",
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m                                                                          \x1b[48;2;10;10;10m\n",
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;92;156;245mBuild\x1b[38;2;255;255;255m \x1b[38;2;128;128;128m·\x1b[38;2;255;255;255m \x1b[38;2;238;238;238mGLM-5.3\x1b[38;2;128;128;128m OpenCode Go · \x1b[1m\x1b[38;2;245;167;66mhigh\x1b[0m\n",
        "             \x1b[38;2;92;156;245m╹\x1b[38;2;30;30;30m▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀\x1b[38;2;255;255;255m\n",
        "             tab agents  ctrl+p commands\n",
    );
    assert_eq!(
        inspect_input_box(oc_empty_plain, "opencode"),
        InputBoxState::Empty
    );
    assert_eq!(
        inspect_input_box(oc_empty_ansi, "OpenCode"),
        InputBoxState::Empty
    );
    assert!(has_input_prompt(oc_empty_ansi, "opencode"));

    // ANSI short draft with `\x1b[48;2;30;30;30m` background proves SGR 48;2 does NOT set dim.
    let oc_short_ansi = concat!(
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m                                                                          \x1b[48;2;10;10;10m\n",
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;238;238;238mopencode draft text\x1b[38;2;255;255;255m\x1b[48;2;10;10;10m\n",
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m                                                                          \x1b[48;2;10;10;10m\n",
        "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;92;156;245mBuild\x1b[38;2;128;128;128m · \x1b[38;2;238;238;238mGLM-5.3\x1b[38;2;128;128;128m · \x1b[1m\x1b[38;2;245;167;66mhigh\x1b[0m\n",
        "             \x1b[38;2;92;156;245m╹\x1b[38;2;30;30;30m▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀\x1b[38;2;255;255;255m\n",
        "             tab agents  ctrl+p commands\n",
    );
    assert_eq!(
        inspect_input_box(oc_short_ansi, "OpenCode"),
        InputBoxState::Draft
    );
    assert!(has_input_prompt(oc_short_ansi, "opencode"));

    let oc_20_typed_lines: String = (1..=20)
        .map(|i| format!("             ┃  oc line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    let oc_20_typed = format!(
        "             ┃\n{oc_20_typed_lines}\n             ┃\n             ┃  Build · GLM-5.3 OpenCode Go · high\n             ╹▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀\n             tab agents  ctrl+p commands\n"
    );
    assert_eq!(
        inspect_input_box(&oc_20_typed, "opencode"),
        InputBoxState::Draft
    );

    let oc_20_pasted = concat!(
        "             ┃\n",
        "             ┃  opencode draft text[Pasted ~20 lines]\n",
        "             ┃\n",
        "             ┃  Build · GLM-5.3 OpenCode Go · high\n",
        "             ╹▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀\n",
        "             tab agents  ctrl+p commands\n",
    );
    assert_eq!(
        inspect_input_box(oc_20_pasted, "opencode"),
        InputBoxState::Draft
    );

    assert_eq!(
        inspect_input_box(
            "OpenCode modal without prompt border\nEsc to close",
            "opencode"
        ),
        InputBoxState::PromptNotFound
    );
    assert!(!has_input_prompt(
        "OpenCode modal without prompt border\nEsc to close",
        "opencode"
    ));
}

#[test]
fn claude_nbsp_prompt_starts_footer() {
    let screen = "3 agents\n❯\u{a0}Try \"fix...\"\n0 background tasks · 1 agent";
    let snap = detect_screen_background_tasks(screen, "claude");
    assert!(snap.has_prompt_chrome && snap.explicit_zero);
    assert_eq!(snap.subagent_count, 1);
}

#[test]
fn ascii_prompt_with_text_requires_nearby_footer_chrome() {
    for body in [
        "> Note: example\n0 background tasks\n3 agents",
        "❯\nprevious turn\n> Note: example\n3 agents",
        "────────────\n> Note: example\na\nb\nc\nd\ne\nf\n0 background tasks",
    ] {
        assert_eq!(
            detect_screen_background_tasks(body, "agy"),
            ScreenBackgroundSnapshot {
                has_screen: true,
                ..Default::default()
            },
            "{body}"
        );
    }
    for prompt in [
        ">",
        "────────────\n> Ask anything",
        "> Ask anything\n────────────",
        "> Ask anything\nOrchestrator │ ctx 42%",
    ] {
        let snap = detect_screen_background_tasks(&format!("{prompt}\n3 agents"), "agy");
        assert!(snap.has_prompt_chrome, "{prompt}");
        assert_eq!(snap.subagent_count, 3, "{prompt}");
    }
}

#[test]
fn footer_shells_counts_and_zero() {
    let s = detect_screen_background_tasks(
        "\x1b[32m> \x1b[0m\r\n────────────\n● [02:41:19] server running\n● [02:34:17] cd app && pnpm dev running\n1 bash · 2 active sub-agents · 3 local agents · 5 background tasks",
        "agy",
    );
    assert!(s.has_screen && s.has_prompt_chrome && !s.explicit_zero);
    assert_eq!(s.shell_count, 2);
    assert_eq!(s.shell_lines.len(), 2);
    assert_eq!(s.shell_lines[0].clock, "02:41:19");
    assert_eq!(s.shell_lines[1].command, "cd app && pnpm dev");
    assert_eq!(s.subagent_count, 3);
    assert_eq!(s.total_count, 5);
    let s = detect_screen_background_tasks("❯ \n3 shells · 2 agents · 2 running tasks", "claude");
    assert_eq!((s.shell_count, s.subagent_count, s.total_count), (3, 2, 2));
    let s = detect_screen_background_tasks("› Ask anything\n0 background tasks", "codex");
    assert!(s.explicit_zero && s.has_prompt_chrome);
    assert_eq!(s.total_count, 0);
}

#[test]
fn body_prose_and_navigation_never_count() {
    assert_eq!(
        detect_screen_background_tasks("  \n\t ", "agy"),
        ScreenBackgroundSnapshot::default()
    );
    let body = "───────────────\n3 shells · 8 agents · 5 running tasks\n● [10:00:00] daemon running\n0 subagents";
    let body_only = ScreenBackgroundSnapshot {
        has_screen: true,
        ..Default::default()
    };
    assert_eq!(detect_screen_background_tasks(body, "agy"), body_only);
    let prompt = format!(
        ">\n{body}\n❯ 9 shells\n───────────────\n ← 3 agents · past 2 agents finished\n`2 agents`\nctx 20%"
    );
    assert_eq!(
        detect_screen_background_tasks(&prompt, "claude"),
        ScreenBackgroundSnapshot {
            has_prompt_chrome: true,
            ..body_only
        }
    );
}

#[test]
fn stale_prompts_and_large_counts() {
    let stale = format!("❯\n{}2 agents", "text\n".repeat(15));
    let s = detect_screen_background_tasks(&stale, "claude");
    assert!(!s.has_prompt_chrome);
    assert_eq!(s.subagent_count, 0);
    let s = detect_screen_background_tasks(
        "❯\n999999999 shells · 1111111111111111111111111 subagents",
        "claude",
    );
    assert_eq!(s.shell_count, 999_999_999);
    assert_eq!(s.subagent_count, 0);
    assert!(!s.explicit_zero);
}
