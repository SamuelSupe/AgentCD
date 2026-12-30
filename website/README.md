# AgentCD documentation site

The [English homepage](https://samuelsupe.github.io/AgentCD/) and [Chinese homepage](https://samuelsupe.github.io/AgentCD/zh/) share a static build. The interactive demo runs a simulation entirely in the browser. It sends no commands to a cluster or observation service.

## Build and preview

Use Linux with Go 1.27.5+, GNU Make, Node.js 20+, npm and Python 3.9+. In the repository root, run the following commands.

```bash
make site-check
cd website
npm run preview
```

Open [the preview](http://localhost:8410/) and [the Chinese version](http://localhost:8410/zh/). The build installs locked npm dependencies and generates HTML, search indexes, API downloads and local assets in `website/dist/`. The preview server serves that directory. Stop it with Ctrl+C.

After editing the site or guides, use `npm run check` from this directory. Run `make site-check` from the repository root after updating Go code, embedded skills or contract definitions.

## Update the content

- Edit [the English guides](../docs/index.md) and [the Chinese guides](../docs/zh/index.md) together. Their section order determines where the language switcher takes readers. The site reads those Markdown files directly. Register new guides in `src/docs.mjs`.
- Update `src/home.mjs` for homepage copy. The bilingual simulation uses `src/demo.mjs` and the state transitions in `assets/release.js`, `assets/handoff.js` and `assets/drift.js`. Keep business observations with the external agent and resource verification with the controller.
- The homepage film at `#film` uses the local `assets/film/agentcd-en` or `agentcd-zh` MP4 and WebP poster pair. Keep the video and poster in the same language. The player requests no video preload. Serve MP4 files with byte-range support so viewers can seek before the full download finishes.
- The API tables are checked against `agentctl schema`, `agentctl schema --all` and `agentctl openapi`. These exports are also available in `dist/files/`, alongside linked skills and examples. Update the binary before rebuilding the site.
- `scripts/check.py` checks local links, fragments, assets, language pairs and search destinations before publishing the output directory. Node tests cover the release scenarios and search behavior.

## Publish a static copy

`make package-all` includes a website archive. Serve the extracted site's contents, including `.nojekyll`, at the web root or under a project path such as `/AgentCD/`. Preserve the directory structure and use an HTTP server with directory indexes. GitHub Pages serves the prebuilt files from the root of the `gh-pages` branch.

The site bundles the Inter font and Lucide icons with their respective licenses. No npm or Go runtime is required on the serving host.
