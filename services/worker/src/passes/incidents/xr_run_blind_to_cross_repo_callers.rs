//! xr. Runs planned and reviewed one repository at a time. A ticket asked
//! to rename the add-to-cart endpoint in the orders service; the planner
//! read only that repository, planned the route and its test, and the
//! reviewer passed the pull request. The storefront and the reading app both
//! call that endpoint, behind the cart page and the cart screen: the app map
//! Chat and `/mcp` read had them, with their lines, and no run asked it.
//!
//! Guarantee: every pass that reads code (planner, coder and the rounds
//! through it, reviewer) is offered the map's lookups, `map_impact` among
//! them, beside the code graph's. A plan whose files reach other
//! repositories on the map goes back once until its design names them under
//! `## Affected elsewhere`, and a citation there that isn't a real place on
//! the map is left out. The reviewer is shown each endpoint the diff changes
//! that other repositories call, with every caller's file:line. With no map
//! nothing is offered and nothing is said.

use crate::passes::code_graph::{offer, Avail, RepoGraphs, Role};
use crate::passes::run_map::{planned, RunMap, AFFECTED_HEADING};

/// A small made-up app map: an orders service, a storefront and a reading
/// app, the two clients calling the service's add-to-cart endpoint.
const GRAPH: &str = r#"{
 "schema": "floorplan/graph@1",
 "meta": {
  "generatedAt": "2030-01-01T00:00:00.000Z",
  "scanAt": "2030-01-01T00:00:00.000Z",
  "rootName": "root",
  "root": "/sandbox/root",
  "audience": "everyone",
  "agent": "none",
  "repos": [
   {
    "path": "orders-api",
    "name": "orders-api",
    "branch": "main",
    "head": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "remote": null
   },
   {
    "path": "reader-app",
    "name": "reader-app",
    "branch": "main",
    "head": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "remote": null
   },
   {
    "path": "shop",
    "name": "shop",
    "branch": "main",
    "head": "cccccccccccccccccccccccccccccccccccccccc",
    "remote": null
   }
  ],
  "counts": {
   "files": 8,
   "loc": 60,
   "unassigned": 0
  }
 },
 "project": {
  "name": "Acme Books",
  "summary": "A bookstore: the storefront, the reading app and the orders service behind both."
 },
 "nodes": [
  {
   "id": "web",
   "parent": null,
   "label": "Storefront",
   "kind": "ui",
   "summary": "Where readers browse books and fill a cart.",
   "details": "",
   "tags": [],
   "paths": [
    "shop"
   ],
   "packages": [],
   "hosts": [],
   "stats": {
    "files": 0,
    "loc": 0,
    "langs": {},
    "repos": [
     "shop"
    ]
   },
   "level": "system"
  },
  {
   "id": "app",
   "parent": null,
   "label": "Reading app",
   "kind": "ui",
   "summary": "The phone app where readers sign in and keep a cart.",
   "details": "",
   "tags": [],
   "paths": [
    "reader-app"
   ],
   "packages": [],
   "hosts": [],
   "stats": {
    "files": 0,
    "loc": 0,
    "langs": {},
    "repos": [
     "reader-app"
    ]
   },
   "level": "system"
  },
  {
   "id": "api",
   "parent": null,
   "label": "Orders service",
   "kind": "service",
   "summary": "Holds carts and turns them into orders.",
   "details": "",
   "tags": [],
   "paths": [
    "orders-api"
   ],
   "packages": [],
   "hosts": [],
   "stats": {
    "files": 0,
    "loc": 0,
    "langs": {},
    "repos": [
     "orders-api"
    ]
   },
   "level": "system"
  }
 ],
 "files": [
  {
   "p": "orders-api/src/carts.js",
   "n": "api",
   "r": "orders-api",
   "l": "javascript",
   "loc": 10,
   "name": "Cart lines",
   "d": "Adds a book to a cart.",
   "s": [
    [
     "router",
     "default",
     12,
     1,
     ""
    ]
   ]
  },
  {
   "p": "orders-api/src/server.js",
   "n": "api",
   "r": "orders-api",
   "l": "javascript",
   "loc": 6,
   "name": "Orders service start",
   "d": "Starts the service and sends cart requests to the carts code."
  },
  {
   "p": "shop/app/cart/page.tsx",
   "n": "web",
   "r": "shop",
   "l": "typescript",
   "loc": 6,
   "name": "Cart page",
   "d": "Shows the cart with a button to add another copy.",
   "s": [
    [
     "CartPage",
     "function",
     4,
     1,
     ""
    ]
   ]
  },
  {
   "p": "shop/lib/cart.ts",
   "n": "web",
   "r": "shop",
   "l": "typescript",
   "loc": 5,
   "name": "Cart request",
   "d": "Sends a cart line to the orders service.",
   "s": [
    [
     "addLine",
     "function",
     2,
     0,
     ""
    ]
   ]
  },
  {
   "p": "reader-app/app/lib/api.ts",
   "n": "app",
   "r": "reader-app",
   "l": "typescript",
   "loc": 6,
   "name": "Server requests",
   "d": "Sends the app's requests to the orders service.",
   "s": [
    [
     "apiPost",
     "function",
     2,
     0,
     ""
    ]
   ]
  },
  {
   "p": "reader-app/app/lib/session.ts",
   "n": "app",
   "r": "reader-app",
   "l": "typescript",
   "loc": 3,
   "name": "Signed-in reader",
   "d": "Says who is signed in, if anyone.",
   "s": [
    [
     "useSession",
     "function",
     1,
     0,
     ""
    ]
   ]
  },
  {
   "p": "reader-app/app/navigation/RootNavigator.tsx",
   "n": "app",
   "r": "reader-app",
   "l": "typescript",
   "loc": 14,
   "name": "App screens",
   "d": "Lists the app's screens.",
   "s": [
    [
     "RootNavigator",
     "function",
     6,
     1,
     ""
    ]
   ]
  },
  {
   "p": "reader-app/app/screens/CartScreen.tsx",
   "n": "app",
   "r": "reader-app",
   "l": "typescript",
   "loc": 12,
   "name": "Cart",
   "d": "Shows the cart with a button to add another copy.",
   "s": [
    [
     "CartScreen",
     "function",
     5,
     1,
     ""
    ]
   ]
  }
 ],
 "routes": [
  {
   "f": "orders-api/src/carts.js",
   "m": "POST",
   "p": "/carts/:id/items",
   "l": 7,
   "h": "router",
   "name": "Add a cart line",
   "d": "Adds a book to the cart."
  }
 ],
 "links": [
  {
   "a": "f:orders-api/src/server.js",
   "b": "f:orders-api/src/carts.js",
   "k": "import",
   "w": 1,
   "names": [
    "default"
   ]
  },
  {
   "a": "f:shop/app/cart/page.tsx",
   "b": "f:shop/lib/cart.ts",
   "k": "import",
   "w": 1,
   "names": [
    "addLine"
   ]
  },
  {
   "a": "f:reader-app/app/navigation/RootNavigator.tsx",
   "b": "f:reader-app/app/lib/session.ts",
   "k": "import",
   "w": 1,
   "names": [
    "useSession"
   ]
  },
  {
   "a": "f:reader-app/app/navigation/RootNavigator.tsx",
   "b": "f:reader-app/app/screens/CartScreen.tsx",
   "k": "import",
   "w": 1,
   "names": [
    "default"
   ]
  },
  {
   "a": "f:reader-app/app/screens/CartScreen.tsx",
   "b": "f:reader-app/app/lib/api.ts",
   "k": "import",
   "w": 1,
   "names": [
    "apiPost"
   ]
  },
  {
   "a": "f:reader-app/app/screens/CartScreen.tsx",
   "b": "f:orders-api/src/carts.js",
   "k": "http",
   "w": 1,
   "labels": [
    "POST /carts/:id/items"
   ],
   "inferred": true,
   "calls": [
    [
     0,
     9
    ]
   ],
   "evidence": [
    {
     "file": "reader-app/app/screens/CartScreen.tsx",
     "line": 9,
     "how": "code",
     "confidence": 0.9
    }
   ]
  },
  {
   "a": "f:shop/lib/cart.ts",
   "b": "f:orders-api/src/carts.js",
   "k": "http",
   "w": 1,
   "labels": [
    "POST /carts/:id/items"
   ],
   "inferred": true,
   "calls": [
    [
     0,
     3
    ]
   ],
   "evidence": [
    {
     "file": "shop/lib/cart.ts",
     "line": 3,
     "how": "code",
     "confidence": 0.9
    }
   ]
  }
 ],
 "flows": [],
 "screens": [
  {
   "id": "screen:web:/cart",
   "url": "/cart",
   "file": "shop/app/cart/page.tsx",
   "app": "web",
   "fw": "next-app",
   "name": "Cart page",
   "description": "Shows the cart.",
   "behind": [
    {
     "id": "f:shop/app/cart/page.tsx",
     "note": "The screen itself",
     "kind": "screen"
    },
    {
     "id": "f:shop/lib/cart.ts",
     "note": "Talks to the server for this screen",
     "kind": "part"
    },
    {
     "id": "r:0",
     "note": "Asks the server to add a cart line",
     "kind": "request"
    }
   ],
   "kind": "screen",
   "source": "coderhelm"
  },
  {
   "id": "screen:app:/(Stack)/CartScreen",
   "url": "/(Stack)/CartScreen",
   "file": "reader-app/app/screens/CartScreen.tsx",
   "app": "app",
   "fw": "react-navigation",
   "name": "CartScreen",
   "description": "Shows the cart.",
   "behind": [
    {
     "id": "f:reader-app/app/screens/CartScreen.tsx",
     "note": "The screen itself",
     "kind": "screen"
    },
    {
     "id": "f:reader-app/app/lib/api.ts",
     "note": "Talks to the server for this screen",
     "kind": "part"
    },
    {
     "id": "r:0",
     "note": "Asks the server to add a cart line",
     "kind": "request"
    }
   ],
   "kind": "screen",
   "source": "coderhelm",
   "nav": {
    "app": "reader-app",
    "navigator": "Stack",
    "group": null,
    "gate": "signed_in",
    "route": null,
    "evidence": [
     {
      "file": "reader-app/app/navigation/RootNavigator.tsx",
      "line": 10,
      "how": "code",
      "confidence": 0.95
     }
    ]
   }
  }
 ]
}"#;

fn acme() -> serde_json::Value {
    let mut g: serde_json::Value = serde_json::from_str(GRAPH).unwrap();
    common::app_map::stamp_repos(
        &mut g,
        &common::app_map::folders(&[
            "acme/shop".into(),
            "acme/orders-api".into(),
            "acme/reader-app".into(),
        ]),
    );
    g
}

const TASKS: &str = "- [ ] src/carts.js: [modify] Rename the add-to-cart endpoint to /:id/lines\n";

#[test]
fn the_planner_names_the_other_repositories_the_endpoint_reaches() {
    let map = RunMap::of(acme(), "acme/orders-api").expect("the map holds the repository");
    // The planner is offered map_impact beside the graph's lookups.
    let graphs = RepoGraphs::with(
        "t",
        1,
        "acme/orders-api",
        Avail::Off,
        Vec::new(),
        "planner",
        0,
    )
    .with_map(RunMap::of(acme(), "acme/orders-api"));
    let mut tools = Vec::new();
    let mut system = String::new();
    assert!(offer(&graphs, Role::Planner, &mut tools, &mut system));
    assert!(tools.iter().any(|t| t.name == "map_impact"));
    assert!(system.contains(AFFECTED_HEADING));

    // The plan as it was: the route and nothing else. It goes back with the
    // callers the map has.
    let files = planned("acme/orders-api", TASKS, &[]);
    let gaps = map.plan_gaps(&files, "## Approach\nRename the route.\n");
    assert_eq!(gaps.len(), 1);
    for at in [
        "shop/lib/cart.ts:3",
        "reader-app/app/screens/CartScreen.tsx:9",
    ] {
        assert!(gaps[0].contains(at), "{}", gaps[0]);
    }

    // The revision names them; a made-up line is left out.
    let design = format!(
        "## Approach\nRename the route.\n\n{AFFECTED_HEADING}\n\
         - shop calls POST /carts/:id/items at shop/lib/cart.ts:3 (Cart page)\n\
         - reader-app calls it at reader-app/app/screens/CartScreen.tsx:9 (CartScreen, signed in)\n\
         - reader-app also at reader-app/app/lib/api.ts:300\n"
    );
    assert!(map.plan_gaps(&files, &design).is_empty());
    let (kept, dropped) = map.checked_design(&design);
    assert_eq!(dropped, 1);
    assert!(kept.contains("shop/lib/cart.ts:3"));
    assert!(!kept.contains("api.ts:300"));
}

#[test]
fn the_reviewer_is_shown_the_endpoints_other_repositories_call() {
    let map = RunMap::of(acme(), "acme/orders-api").unwrap();
    let patch = "@@ -6,3 +6,3 @@\n const router = express.Router();\n-router.post('/:id/items', async (req, res) => {\n+router.post('/:id/lines', async (req, res) => {\n   await addLine(req.params.id, req.body);\n";
    let section = map.review_section(&[("src/carts.js".into(), patch.into())]);
    assert!(
        section.contains("POST /carts/:id/items (orders-api/src/carts.js:7)"),
        "{section}"
    );
    assert!(section.contains("called from shop/lib/cart.ts:3 (shop)"));
    assert!(section.contains("called from reader-app/app/screens/CartScreen.tsx:9 (reader-app)"));
    assert!(section.contains("breaking change"));
}

#[test]
fn without_a_map_nothing_is_offered_or_said() {
    assert!(RunMap::of(acme(), "acme/not-on-the-map").is_none());
    let graphs = RepoGraphs::with(
        "t",
        1,
        "acme/orders-api",
        Avail::Off,
        Vec::new(),
        "coder",
        0,
    );
    let mut tools = Vec::new();
    let mut system = String::new();
    assert!(!offer(&graphs, Role::Coder, &mut tools, &mut system));
    assert!(tools.is_empty() && system.is_empty());
}
