// The forges nodule's component entry: serves the forge reads from github.com. The fixture build
// for the component tests replaces `FORGES_GITHUB_API` with a loopback origin (rolldown.config.mjs).
import { defineNodule } from "@townframe/big_ndk_ts/wasi";
import { GITHUB_COM, githubReads } from "./github.ts";

declare const FORGES_GITHUB_API: string | undefined;

export const handler = defineNodule(
  githubReads(
    typeof FORGES_GITHUB_API === "string"
      ? { instance: GITHUB_COM.instance, api: FORGES_GITHUB_API }
      : GITHUB_COM,
  ),
);
