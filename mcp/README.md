<!-- mcp-name: io.github.TrelisResearch/trelis-mcp -->

# `trelis-mcp`

Official Model Context Protocol (MCP) server for **[Trelis Speech API](https://trelis.com/api/)** (`https://api.trelis.com`) with strict Zero Data Retention (AICPA SOC 2 Type I engaged with Sensiba LLP).

Give Claude Code, Cursor, Claude Desktop, Codex, or Antigravity direct tools to:
- **Separate overlapping speakers** into isolated 48 kHz 24-bit FLAC tracks (`trelis_separate_speakers`, 1 to 14 speakers, 9 languages, zero hints).
- **Transcribe single-speaker or 14-speaker audio** up to 4 hours (`trelis_transcribe`: `single-speaker-transcription`, `multispeaker-transcription`, or Hindi/Hinglish `tara`, with JSON/SRT/VTT outputs and filler control).
- **Inspect live pricing, models, and account balance** (`trelis_get_pricing`, `trelis_list_models`, `trelis_account_balance`).

> Sign in with GitHub or Google at **[console.trelis.com](https://console.trelis.com)** for `$0.25` instant no-card sandbox credits (`12.5` audio hours of batch ASR or `4+` hours of speaker separation). Live rate card: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing).

## Quick Setup

### Claude Code

```bash
claude mcp add trelis -e TRELIS_API_KEY=tk_live_... -- uvx trelis-mcp
```

### Cursor / Claude Desktop / Antigravity (`mcpServers` JSON)

```json
{
  "mcpServers": {
    "trelis": {
      "command": "uvx",
      "args": ["trelis-mcp"],
      "env": {
        "TRELIS_API_KEY": "tk_live_..."
      }
    }
  }
}
```

## Tools

| Tool | Auth required | What it does |
| --- | --- | --- |
| `trelis_transcribe` | `TRELIS_API_KEY` | Transcribe local audio (`single-speaker-transcription`, `multispeaker-transcription`, or `tara`); auto-handles large direct uploads and async batch polling. |
| `trelis_separate_speakers` | `TRELIS_API_KEY` | Split a mono recording into isolated 48 kHz 24-bit FLAC speaker tracks and save them locally. |
| `trelis_get_pricing` | None | Fetch live per-hour rates from `GET /v1/pricing`. |
| `trelis_list_models` | None | List hosted models, aliases, datacenter region, and ZDR policy from `GET /v1/models`. |
| `trelis_account_balance` | `TRELIS_API_KEY` | Return prepaid balance, current month spend, and RPM tier. |

## Links

- API & Pricing: https://trelis.com/api/
- Agent-readable API reference: https://trelis.com/llms.txt
- Security & Zero Data Retention: https://trelis.com/security/
- Source: https://github.com/TrelisResearch/trelis-sdk/tree/main/mcp
