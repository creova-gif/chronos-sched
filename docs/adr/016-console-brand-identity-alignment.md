# ADR-016: Embedded Console Brand Identity Alignment
- **Status:** Accepted
- **Owner:** Justin Mafie

## Context
The embedded web console (`internal/ui/index.html`) shipped before the ChronosSched
brand identity was locked. Its palette used generic SaaS colors (sky-blue `#38bdf8`
accent/focus ring, slate-blue surfaces `#0b0f17`/`#121826`, Tailwind semantics
`#22c55e`/`#ef4444`) and a generic system font stack — visually indistinguishable
from any dashboard and inconsistent with the brand kit (Junction mark, instrument
blacks, Signal Amber, IBM Plex).

## Decision
Re-skin the console to brand tokens without changing behavior or a11y features:
- Surfaces: `#0C0E12` bg / `#16191F` surface / `#1F232B` raised, borders `#2A2E36`.
- Accent: Signal Amber `#FFB000` (focus ring, primary buttons, links, checkbox
  accent); primary buttons use `#0C0E12` ink on amber (≈8.5:1, AA).
- Semantics: ok `#22C36B`, err `#E5484D`, warn reuses Signal Amber (amber is the
  attention/junction color in the identity system).
- Type: `"IBM Plex Mono"` and `"IBM Plex Sans"` prepended to the fallback stacks.
- Brand chrome: Junction-mark inline SVG in the header, `<title>` renamed to
  "ChronosSched Console", `theme-color` meta, and an inline-SVG favicon.
- Preserved existing accessibility features: skip link, `:focus-visible` ring
  (now amber), `aria-live` status banner, `aria-busy` on main, per-control
  `aria-label`s. Muted text `#9BA1A9` keeps ≥7:1 on the new surfaces.

## Alternatives Considered
- Keep existing palette: rejected; the console is a shipped product surface and
  should carry the locked identity.
- Amber `--warn` distinct hue (`#F59E0B` etc.): rejected; a second amber weakens
  the single-accent rule, and warnings are the attention channel in this brand.
- Custom font loading (WOFF2 via `@font-face`): deferred; the console is embedded
  and offline-first, so system-installed Plex with graceful fallback is correct.

## Consequences & Failure Modes
- Users without IBM Plex installed see the previous fallback stacks — acceptable.
- Warn badges now share the accent color; distinguishable by badge semantics, not
  hue (already flagged in the brand kit: never rely on color alone).
- Docs preview asset `docs/assets/chronos-console-preview.svg` was remapped to the
  same token palette in the same change to keep docs representative of the UI.
