import { h } from "vue";
import { useData } from "vitepress";
import DefaultTheme from "vitepress/theme";
import "./style.css";

// A line above every page: the site is built from master, so it can describe what the latest release doesn't have
// yet. The version comes from the workspace's Cargo.toml (config.mts), which `scripts/version.ts` sets at each release.
function ReleaseBanner() {
  const { theme } = useData();
  const version: string | undefined = theme.value.latestRelease;
  if (!version) return null;
  return h("div", { class: "release-banner" }, [
    "These docs follow master. The latest release is ",
    h("a", { href: `${theme.value.repo}/releases/tag/v${version}` }, `v${version}`),
    "; newer changes are under Unreleased in the ",
    h("a", { href: `${theme.value.repo}/blob/master/CHANGELOG.md` }, "changelog"),
    ".",
  ]);
}

export default {
  extends: DefaultTheme,
  Layout: () => h(DefaultTheme.Layout, null, { "layout-top": () => h(ReleaseBanner) }),
};
