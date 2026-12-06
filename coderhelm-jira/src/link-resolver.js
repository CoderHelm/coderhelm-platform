// The resolver behind "Link my CoderHelm account" (manifest: linkResolver).
// The work and its tests are in link.js; this file only wires it to Forge.

const Resolver = require("@forge/resolver").default;
const { linkAccount } = require("./link");

const resolver = new Resolver();

// `context.accountId` is the person who opened the action, set by Forge.
resolver.define("linkAccount", ({ payload, context }) => linkAccount(payload, context));

exports.handler = resolver.getDefinitions();
