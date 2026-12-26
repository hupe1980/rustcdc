# Documentation site

The source of <https://hupe1980.github.io/rustcdc>, built with [Zola](https://www.getzola.org).
CI pins the version in `.github/workflows/pages.yml`.

```bash
zola --root site serve    # http://127.0.0.1:1111, live reload
zola --root site build    # output in site/public/
zola --root site check    # also checks external links
```

| Path | What it is |
|---|---|
| `config.toml` | `base_url`, the release version, the FAQ and the sidebar menu |
| `content/_index.md` | The landing page's configuration sample; the rest is `templates/index.html` |
| `content/docs/` | Every guide, for the server and the library |
| `templates/` | Tera templates. `partials/head.html` holds the SEO tags; each page type emits its JSON-LD |
| `sass/main.scss` | The stylesheet |
| `static/` | Scripts, icons, the Open Graph image, `robots.txt`, `llms.txt` |

## Writing a page

```toml
+++
title = "Page title"           # the h1, breadcrumb and <title>
description = "One sentence."  # 120-160 characters: meta description, lede and search result
weight = 30                    # previous/next order

[extra]
seo_title = "Search title"      # optional: the <title>, where the heading alone says too little
+++
```

- Start with text that answers the title. The template renders the h1, the description and the
  table of contents.
- Link with `[text](@/docs/concepts.md#3-delivery-contracts)`. A page or heading that does not
  exist fails the build. Zola's anchors differ from GitHub's: `[sink.codec]` becomes `sink-codec`.
- Add the page to `[[extra.nav]]` in `config.toml`, to `content/docs/_index.md` and to
  `static/llms.txt`. The policy gate fails when the menu and the files disagree.
- Tera syntax does nothing in content: `skip_content_templating` is on, because code samples
  contain `{{`.

## Code samples are tested

- `crates/rustcdc/src/lib.rs` includes the library pages, so `cargo test -p rustcdc --doc
  --all-features` compiles their Rust blocks. Mark a block that cannot compile `ignore` and say
  why. A new page with Rust blocks needs an `include_str!` line there.
- `crates/rustcdc-server/tests/config_schema.rs` checks every TOML block against the
  configuration schema.

## Changing the address

Set `base_url` in `config.toml`, the `Sitemap:` line in `static/robots.txt` and the links in
`static/llms.txt`. A custom domain also needs `static/CNAME`.
