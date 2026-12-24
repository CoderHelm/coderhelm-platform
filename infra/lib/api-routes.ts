/**
 * The HTTP API's routes and how API Gateway authorizes each one
 * (services/gateway/api-routes.json). The gateway's authorizer
 * (services/gateway/src/authorizer.rs) reads the same table, so a route and
 * its rule can't drift apart. docs/self-host/security.md, "Security Hub",
 * says which routes stay public and why.
 */
import * as fs from "fs";
import { ResolvedConfig } from "./config";
import { repoPath } from "./paths";

/** How API Gateway authorizes a route. */
export type RouteAuth = "credential" | "credential_or_none" | "mcp" | "signature" | "github_oidc" | "public";
export type RouteMethod = "GET" | "POST" | "PUT" | "DELETE" | "OPTIONS";

export interface ApiRoute {
  path: string;
  methods: RouteMethod[];
  auth: RouteAuth;
  /** signature: whose header (github, stripe, relay, sns, task, slack, bot_framework, chat). */
  signature?: string;
  /**
   * signature: the header API Gateway requires before it calls the authorizer.
   * It takes an authorizer of its own, with its own Lambda permission. Without
   * it the route shares the credential authorizer, and the function alone
   * refuses a request without the header.
   */
  header?: string;
  /** Where the route exists: hosted (layout split), self_hosted (single-origin), hybrid (the hosted side of hybrid). */
  only?: "hosted" | "self_hosted" | "hybrid";
  /** Why a public route (or one that lets a request without a credential through) is so. */
  why?: string;
}

/** The authorizers a route can name (one Lambda function behind the Lambda ones). */
export const LAMBDA_AUTHS: RouteAuth[] = ["credential", "credential_or_none", "mcp", "signature"];

/** GitHub Actions OIDC tokens: who issues them, and the audience CI asks for (gateway routes/tests.rs). */
export const GITHUB_OIDC_ISSUER = "https://token.actions.githubusercontent.com";
export const GITHUB_OIDC_AUDIENCE = "coderhelm";

export const API_ROUTES_FILE = repoPath("services", "gateway", "api-routes.json");

/** Every route in the table. */
export function allApiRoutes(): ApiRoute[] {
  return JSON.parse(fs.readFileSync(API_ROUTES_FILE, "utf8")).routes as ApiRoute[];
}

/** The routes this deployment has. */
export function apiRoutesFor(cfg: ResolvedConfig): ApiRoute[] {
  return allApiRoutes().filter((r) => {
    switch (r.only) {
      case undefined:
        return true;
      case "hosted":
        return cfg.layout === "split";
      case "self_hosted":
        return cfg.layout === "single-origin";
      case "hybrid":
        return !!cfg.hybrid;
      default:
        throw new Error(`api-routes.json: unknown "only" ${r.only} on ${r.path}`);
    }
  });
}
