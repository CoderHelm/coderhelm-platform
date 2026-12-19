// CoderHelm's detectors (coderhelm/) on small made-up sources, one folder per case:
// outside services, calls through wrappers and GraphQL, infra to code (Terraform,
// CloudFormation/SAM, Serverless, CDK, deploy workflows), webhooks, data links and screens
// (React Navigation, Expo Router at its real root, Sanity, screens a dynamic route dispatches to, Flutter, Android,
// iOS). The driver test (driver.test.mjs) runs them all on the fernway fixture.
//
//   node --test services/worker/floorplan/coderhelm.test.mjs
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadFloorplan } from './coderhelm/lib/fp.mjs';
import { escapeRe } from './coderhelm/lib/text.mjs';
import { yaml } from './coderhelm/lib/fp.mjs';
import { guardYaml, YAML_MAX_BYTES } from './coderhelm/yaml-guard.mjs';
import { findServices, CATALOG } from './coderhelm/externals.mjs';
import { findCalls } from './coderhelm/calls.mjs';
import * as infra from './coderhelm/infra/join.mjs';
import { webhooks, dataLinks } from './coderhelm/hooks.mjs';
import * as screens from './coderhelm/screens.mjs';
import * as EXPO from './coderhelm/screens/expo-router.mjs';
import * as RN from './coderhelm/screens/react-navigation.mjs';
import * as SANITY from './coderhelm/screens/sanity.mjs';
import * as DISPATCH from './coderhelm/screens/dispatch.mjs';
import * as FLUTTER from './coderhelm/screens/flutter.mjs';
import * as ANDROID from './coderhelm/screens/android.mjs';
import * as IOS from './coderhelm/screens/ios.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const SKILL = path.resolve(HERE, '../../../vendor/floorplan/skills/floorplan');
await loadFloorplan(SKILL);

/** A folder holding `files` ({path: text}). */
function tree(files) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ch-detect-'));
  for (const [p, t] of Object.entries(files)) { fs.mkdirSync(path.dirname(path.join(dir, p)), { recursive: true }); fs.writeFileSync(path.join(dir, p), t); }
  return dir;
}

test('outside services: catalog packages, SDK clients, env families, and no boxes for unknown hosts', () => {
  const root = tree({
    'shop/package.json': JSON.stringify({ dependencies: { '@sentry/node': '8.0.0', '@shopify/flash-list': '1.0.0' } }),
    'shop/src/pay.ts': "import { SQSClient } from '@aws-sdk/client-sqs';\nconst base = process.env.ACMEPAY_API_URL;\nexport const go = () => fetch(`${base}/charge`);\n",
    'shop/src/own.ts': 'const api = process.env.NEXT_PUBLIC_SHOP_API_URL;\nconst video = process.env.VIDEO_ENCODER_BASE_URL;\n',
    'shop/src/links.ts': "export const icon = fetch('https://cdn.unknownhost.example-assets.io/x.png');\n",
    'shop/src/pay.test.ts': "const k = process.env.TESTVENDOR_API_URL;\n",
    'shop/lambdas/video-encoder/index.js': 'exports.handler = async () => ({});\n',
  });
  const { services, otherHosts, dropped } = findServices(root, ['shop']);
  assert.equal(services.sentry.how, 'catalog');
  assert.ok(!services.shopify, 'a UI package is not the vendor');
  assert.equal(services['aws:sqs'].how, 'sdk');
  assert.equal(services['env:acmepay'].how, 'env');
  assert.equal(services['env:acmepay'].inferred, true);
  assert.deepEqual(services['env:acmepay'].evidence[0], { file: 'shop/src/pay.ts', line: 2, how: 'inferred', confidence: 0.6 });
  // the team's own endpoints: a repository name and a deployed function's folder
  assert.ok(!services['env:shop'] && !services['env:video']);
  assert.deepEqual(dropped, ['NEXT_PUBLIC_SHOP_API_URL', 'VIDEO_ENCODER_BASE_URL']);
  assert.ok(!services['env:testvendor'], 'tests are never evidence');
  assert.ok(!Object.keys(services).some((k) => k.startsWith('host:')));
  assert.deepEqual(otherHosts.map((h) => h.host), ['example-assets.io']);
});

test('outside services: booking and scheduling vendors across industries, by package, host and env', () => {
  const root = tree({
    'shop/package.json': JSON.stringify({ dependencies: { '@duffel/api': '3.0.0', nylas: '7.0.0', '@calcom/embed-react': '1.5.0' } }),
    'shop/src/tables.ts': "export const t = () => fetch('https://platform.opentable.com/sync/v2/availability');\n",
    'shop/src/rooms.ts': "export const r = () => fetch('https://api.cloudbeds.com/api/v1.2/getRooms');\n",
    'shop/src/visits.ts': "export const v = () => fetch('https://api.zocdoc.com/v1/appointments');\n",
    'shop/src/stays.ts': "export const s = () => fetch('https://distribution-xml.booking.com/json/bookings');\n",
    'shop/src/salon.ts': 'const base = process.env.VAGARO_API_URL;\nexport const a = () => fetch(`${base}/appointments`);\n',
    'shop/src/meet.ts': 'const base = process.env.CALENDLY_API_URL;\nexport const m = () => fetch(`${base}/scheduled_events`);\n',
    'shop/src/tickets.ts': 'const base = process.env.TICKET_TAILOR_API_URL;\nexport const e = () => fetch(`${base}/v1/events`);\n',
  });
  const { services } = findServices(root, ['shop']);
  for (const v of ['duffel', 'nylas', 'cal.com']) assert.equal(services[v]?.how, 'catalog', v);
  for (const v of ['opentable', 'cloudbeds', 'zocdoc', 'booking.com', 'vagaro', 'calendly', 'ticket-tailor']) assert.ok(services[v], v);
  for (const v of ['duffel', 'opentable', 'cloudbeds', 'zocdoc', 'vagaro', 'calendly', 'ticket-tailor']) assert.equal(CATALOG[v][3], 'booking', v);
  assert.ok(Object.values(CATALOG).filter((e) => e[3] === 'booking').length >= 25);
  assert.ok(!Object.keys(services).some((k) => k.startsWith('env:')), Object.keys(services).join(', '));
});

test('calls: URL maps, wrappers of wrappers, a wrapper passed as a value, Nest proxies and GraphQL', () => {
  const root = tree({
    'web/src/urls.ts': "export const accountUrlMap = {\n  profile: '/members/profile',\n  cards: '/members/cards',\n};\n",
    'web/src/http.ts': "export async function apiGet(path: string) {\n  const res = await fetch(`${process.env.NEXT_PUBLIC_API_BASE}${path}`);\n  return res.json();\n}\nexport async function getJson(path: string) {\n  return apiGet(path);\n}\n",
    'web/src/profile.ts': "import { accountUrlMap } from './urls';\nimport { apiGet, getJson } from './http';\nexport const p = () => apiGet(accountUrlMap.profile);\nexport const c = () => getJson('/members/cards');\nexport const s = () => useSWR('/members/settings', apiGet);\n",
    'web/src/schedule.ts': "import { gql } from '@apollo/client';\nexport const Q = gql`\n  query Classes($day: String) {\n    # the day's classes\n    classes(day: $day) { id }\n  }\n`;\n",
    'web/src/profile.test.ts': "apiGet('/members/secret');\n",
    'api/src/resolver.ts': "import { Resolver, Query } from '@nestjs/graphql';\n@Resolver()\nexport class ClassResolver {\n  @Query(() => [String])\n  classes() { return []; }\n}\n",
    'api/src/proxy.module.ts': "import { createProxyMiddleware } from 'http-proxy-middleware';\nconst PARTNER_PATH = 'partner';\nexport class ProxyModule {\n  configure(c) {\n    c.apply(createProxyMiddleware({ target: process.env.PARTNER_API })).forRoutes({ path: `/${PARTNER_PATH}*` });\n  }\n}\n",
    'web/src/partner.ts': "import { apiGet } from './http';\nexport const x = () => apiGet('/partner/orders/7');\n",
  });
  const routes = [{ m: 'GET', p: '/members/profile', f: 'api/src/members.ts' }, { m: 'GET', p: '/members/:id', f: 'api/src/members.ts' }, { m: 'GET', p: '/members/settings', f: 'api/src/members.ts' }];
  const { links, extraRoutes } = findCalls(root, ['api', 'web'], routes);
  const by = (file, p) => links.find((l) => l.file === file && l.routeP === p);
  assert.equal(by('web/src/profile.ts', '/members/profile').via, 'wrapper:apiGet');
  assert.equal(by('web/src/profile.ts', '/members/:id').path, '/members/cards', 'wrapper of a wrapper, matched to the :param route');
  assert.match(by('web/src/profile.ts', '/members/settings').via, /^passed:apiGet/);
  assert.deepEqual(extraRoutes.map((r) => [r.p, r.kind]).sort(), [['/graphql#classes', 'graphql'], ['/partner*', 'nest_proxy']]);
  assert.equal(extraRoutes.find((r) => r.kind === 'nest_proxy').targetEnv, 'PARTNER_API');
  const gq = by('web/src/schedule.ts', '/graphql#classes');
  assert.equal(gq.routeF, 'api/src/resolver.ts');
  const proxied = by('web/src/partner.ts', '/partner*');
  assert.equal(proxied.wildcard, true);
  assert.equal(proxied.path, '/partner/orders/7', 'a wildcard keeps the path the client asks for');
  assert.ok(!links.some((l) => /\.test\./.test(l.file)));
});

test('Terraform: module outputs, CloudFront origins, triggers, placeholder code joined through the deploy workflow', () => {
  const root = tree({
    'infra/envs/prod/main.tf': 'module "thumbs" {\n  source = "../../modules/thumbs"\n  env    = "prod"\n}\nmodule "cdn" {\n  source = "../../modules/cdn"\n  origin = module.thumbs.url_domain\n  alias  = "img.example-fernway.dev"\n}\n',
    'infra/modules/thumbs/main.tf': 'variable "env" {}\nresource "aws_lambda_function" "thumb" {\n  function_name = "${var.env}-thumbs"\n  filename      = "placeholder.zip"\n  handler       = "index.handler"\n  lifecycle {\n    ignore_changes = [filename, source_code_hash]\n  }\n}\nresource "aws_lambda_function_url" "thumb" {\n  function_name      = aws_lambda_function.thumb.function_name\n  authorization_type = "NONE"\n}\nresource "aws_cloudwatch_event_rule" "nightly" {\n  schedule_expression = "rate(1 day)"\n}\nresource "aws_cloudwatch_event_target" "nightly" {\n  rule = aws_cloudwatch_event_rule.nightly.name\n  arn  = aws_lambda_function.thumb.arn\n}\n',
    'infra/modules/thumbs/outputs.tf': 'output "url_domain" {\n  value = aws_lambda_function_url.thumb.function_url\n}\n',
    'infra/modules/cdn/main.tf': 'variable "origin" {}\nvariable "alias" {}\nresource "aws_cloudfront_distribution" "this" {\n  aliases = [var.alias]\n  origin {\n    domain_name = var.origin\n    origin_id   = "o"\n  }\n}\n',
    'app/lambdas/thumbs/index.mjs': 'export const handler = async () => ({ statusCode: 200 });\n',
    'app/src/image.ts': "export const src = (p: string) => `https://img.example-fernway.dev/${p}`;\n",
    'app/.github/workflows/thumbs.yml': 'on:\n  push:\n    paths: ["lambdas/thumbs/**"]\njobs:\n  deploy:\n    runs-on: ubuntu-latest\n    steps:\n      - run: |\n          cd lambdas/thumbs\n          zip -r f.zip .\n          aws lambda update-function-code --function-name prod-thumbs --zip-file fileb://f.zip\n',
  });
  const o = infra.analyse(root);
  const unit = 'infra/modules/thumbs:aws_lambda_function.thumb';
  assert.equal(o.units[unit].placeholder, true);
  const via = (v) => o.edges.filter((e) => e.via === v);
  assert.deepEqual(via('function_url').map((e) => e.b), [unit]);
  assert.deepEqual(via('eventbridge_target').map((e) => e.b), [unit]);
  const origin = via('cloudfront_origin')[0];
  assert.deepEqual([origin.a, origin.b, origin.how], ['domain:img.example-fernway.dev', unit, 'exact']);
  const deploy = via('deploy_workflow')[0];
  // the name is exact, the folder comes from a `cd` in a step with no working-directory: inferred
  assert.deepEqual([deploy.a, deploy.b, deploy.how], ['f:app/lambdas/thumbs/index.mjs', unit, 'inferred']);
  assert.ok(!via('iac_source').length, 'a placeholder package names no source');
  const call = via('domain_literal')[0];
  assert.deepEqual([call.a, call.unit], ['f:app/src/image.ts', unit]);
});

test('CloudFormation, SAM, Serverless and CDK: functions, their sources and their event sources', () => {
  const root = tree({
    'sam/template.yaml': "AWSTemplateFormatVersion: '2010-09-09'\nTransform: AWS::Serverless-2016-10-31\nResources:\n  Uploads:\n    Type: AWS::S3::Bucket\n  Thumb:\n    Type: AWS::Serverless::Function\n    Properties:\n      CodeUri: src/thumb/\n      Handler: app.handler\n      Events:\n        Upload:\n          Type: S3\n          Properties:\n            Bucket: !Ref Uploads\n            Events: s3:ObjectCreated:*\n",
    'sam/src/thumb/app.js': 'exports.handler = async () => {};\n',
    'sls/serverless.yml': 'service: notes\nprovider:\n  name: aws\nfunctions:\n  list:\n    handler: handlers/list.main\n    events:\n      - http:\n          path: notes\n          method: get\n',
    'sls/handlers/list.js': 'module.exports.main = async () => ({});\n',
    'cdk/cdk.json': '{"app": "npx ts-node bin/app.ts"}\n',
    'cdk/lib/stack.ts': "import * as lambda from 'aws-cdk-lib/aws-lambda';\nimport { SqsEventSource } from 'aws-cdk-lib/aws-lambda-event-sources';\nimport * as path from 'path';\nexport class S {\n  constructor(scope) {\n    const worker = new lambda.Function(this, 'Worker', {\n      handler: 'index.handler',\n      code: lambda.Code.fromAsset(path.join(__dirname, '../functions/worker')),\n    });\n    worker.addEventSource(new SqsEventSource(queue));\n  }\n}\n",
    'cdk/functions/worker/index.js': 'exports.handler = async () => {};\n',
  });
  const o = infra.analyse(root);
  const src = o.edges.filter((e) => e.via === 'iac_source').map((e) => [e.a, e.b]).sort();
  assert.deepEqual(src, [['f:cdk/functions/worker/index.js', 'cdk/lib/stack.ts:Worker'], ['f:sam/src/thumb/app.js', 'sam/template.yaml:Thumb'], ['f:sls/handlers/list.js', 'sls/serverless.yml:list']]);
  assert.ok(o.edges.some((e) => e.via === 's3_notification' && e.a === 's3:sam/template.yaml:Uploads' && e.b === 'sam/template.yaml:Thumb'));
  assert.ok(o.edges.some((e) => e.via === 'api_integration' && e.b === 'sls/serverless.yml:list' && e.label === 'get notes'));
  assert.ok(o.edges.some((e) => e.via === 'event_source_mapping' && e.b === 'cdk/lib/stack.ts:Worker'));
});

test('detectors read hostile code in linear time, and names are matched literally', () => {
  // Each pattern below once backtracked exponentially: 26 repeats took about 40 seconds.
  const many = (s, n) => Array(n).fill(s).join('');
  const root = tree({
    'cdk/lib/stack.ts': "import * as targets from 'aws-cdk-lib/aws-events-targets';\nnew targets.LambdaFunction(" + many('this.', 26) + ");\n",
    'studio/sanity.config.ts': "import { defineConfig } from 'sanity';\nimport { structureTool } from 'sanity/structure';\nexport default defineConfig({ plugins: [structureTool()] });\n",
    'studio/schemas/post.ts': "export default { name: 'post', title: 'Post', type: 'document', fields: [] };\n",
    'studio/structure.ts': "export const s = (S) => S.list().items([\n  ...S.documentTypeListItems().filter((i) => ![\"-\"" + many(' "-"', 26) + ".includes(i.getId())),\n]);\n",
  });
  const t0 = Date.now();
  infra.analyse(path.join(root, 'cdk'));
  SANITY.detect(path.join(root, 'studio'));
  assert.ok(Date.now() - t0 < 5000, `took ${Date.now() - t0} ms`);
  const name = 'a.b$c(d)[e]\\f*+?^{}|';
  assert.ok(new RegExp(`^${escapeRe(name)}$`).test(name));
  assert.ok(!new RegExp(`^${escapeRe('a.b')}$`).test('axb'));
});

test('YAML the vendored reader can\'t read within the time limit, or over the size cap, is left out of the snapshot', async () => {
  // A line the vendored reader's anchor pattern backtracks exponentially on: alone it would run
  // for hours. The guard stops it at the time limit and moves only that file aside.
  const root = tree({
    'shop-api/serverless.yml': 'service: shop\nprovider:\n  name: aws\nfunctions: ' + Array(40).fill('&a').join('') + ' x\n',
    'shop-api/template.yaml': 'Resources:\n  Bucket:\n    Type: AWS::S3::Bucket\n',
    'shop-api/big.yml': 'a: ' + 'x'.repeat(2000) + '\n',
    'shop-web/node_modules/pkg/ci.yml': 'functions: ' + Array(40).fill('&a').join('') + ' x\n',
  });
  const aside = fs.mkdtempSync(path.join(os.tmpdir(), 'ch-aside-'));
  const t0 = Date.now();
  const left = await guardYaml(root, SKILL, { aside, timeMs: 1500, maxBytes: 1024 });
  assert.ok(Date.now() - t0 < 10000, `took ${Date.now() - t0} ms`);
  assert.deepEqual(left, [{ file: 'shop-api/big.yml', why: 'size' }, { file: 'shop-api/serverless.yml', why: 'time' }]);
  assert.ok(!fs.existsSync(path.join(root, 'shop-api/serverless.yml')) && fs.existsSync(path.join(aside, 'shop-api/serverless.yml')));
  assert.ok(fs.existsSync(path.join(root, 'shop-api/template.yaml')), 'a file that reads in time stays');
  assert.ok(fs.existsSync(path.join(root, 'shop-web/node_modules/pkg/ci.yml')), 'dependency folders are not read');
  assert.equal(yaml('a: ' + 'x'.repeat(YAML_MAX_BYTES)), null, 'the detectors never read past the cap either');
});

test('webhooks are named from the vendor beside the hook word; data links join ETL writes to ORM entities', () => {
  const root = tree({
    'api/src/hooks.ts': "// verifies the stripe-signature header\nexport const h = (req) => stripe.webhooks.constructEvent(req.body, req.headers['stripe-signature'], 'whsec');\n",
    'api/src/events.ts': 'export const list = () => [];\n',
    'api/src/product.entity.ts': "@Entity('product')\nexport class Product {}\n",
    'etl/dags/load.py': 'def run(h):\n    h.run("INSERT INTO product (id) VALUES (1)")\n    h.run("SELECT * FROM product")\n',
  });
  const routes = [{ m: 'POST', p: '/webhooks/stripe', f: 'api/src/hooks.ts', l: 2 }, { m: 'POST', p: '/api/events', f: 'api/src/events.ts' }, { m: 'GET', p: '/webhooks/stripe/status', f: 'api/src/hooks.ts' }];
  const w = webhooks(root, routes, {});
  assert.deepEqual(w.map((x) => [x.vendor, x.route, x.signature]), [['stripe', 0, true]]);
  const d = dataLinks(root, ['api', 'etl']);
  assert.deepEqual(d.links.map((l) => [l.file, l.entity, l.mode, l.table]), [['etl/dags/load.py', 'api/src/product.entity.ts', 'write', 'product']]);
});

test('screens: React Navigation gates, Expo Router at its real root, Sanity, dispatched screens, Flutter, Android, iOS', () => {
  const root = tree({
    'rn/package.json': JSON.stringify({ dependencies: { 'react-native': '0.76.0', '@react-navigation/native-stack': '7.0.0' } }),
    'rn/app/Root.tsx': "import { createNativeStackNavigator } from '@react-navigation/native-stack';\nimport Home from './Home';\nimport Login from './Login';\nconst Stack = createNativeStackNavigator();\nexport default function Root({ token }) {\n  return (\n    <Stack.Navigator>\n      {token ? (\n        <Stack.Screen name=\"Home\" component={Home} />\n      ) : (\n        <Stack.Screen name=\"Login\" component={Login} />\n      )}\n    </Stack.Navigator>\n  );\n}\n",
    'rn/app/Home.tsx': "import { View } from 'react-native';\nexport default function Home() { return <View />; }\n",
    'rn/app/Login.tsx': "import { View } from 'react-native';\nexport default function Login({ navigation }) { navigation.navigate('Home'); return <View />; }\n",
    'ex/package.json': JSON.stringify({ dependencies: { 'expo-router': '4.0.0' } }),
    'ex/app/routes/_layout.tsx': "import { Stack } from 'expo-router';\nexport default function L() { return <Stack />; }\n",
    'ex/app/routes/(app)/_layout.tsx': "import { Redirect, Stack } from 'expo-router';\nexport default function L({ isSignedIn }) {\n  if (!isSignedIn) return <Redirect href=\"/sign-in\" />;\n  return <Stack />;\n}\n",
    'ex/app/routes/(app)/index.tsx': "import { Link } from 'expo-router';\nexport default function I() { return <Link href=\"/sign-in\" />; }\n",
    'ex/app/routes/sign-in.tsx': 'export default function S() { return null; }\n',
    'ex/app/components/Card.tsx': "import { View } from 'react-native';\nexport default function Card() { return <View />; }\n",
    'studio/sanity.config.ts': "import { defineConfig } from 'sanity';\nimport { structureTool } from 'sanity/structure';\nexport default defineConfig({ basePath: '/studio', plugins: [structureTool()] });\n",
    'studio/schemas/post.ts': "export default { name: 'post', title: 'Post', type: 'document', fields: [] };\n",
    'site/app/[...slug]/page.tsx': "const pages = { post: Post, shelf: Shelf, club: Club };\nexport default function P({ doc }) { const C = pages[doc._type]; return <C />; }\n",
    'fl/pubspec.yaml': 'name: fl\n',
    'fl/lib/router.dart': "final router = GoRouter(routes: [\n  GoRoute(path: '/', builder: (c, s) => const HomePage()),\n  GoRoute(path: '/settings', builder: (c, s) => const SettingsPage()),\n]);\n",
    'droid/app/src/main/AndroidManifest.xml': '<manifest package="com.example.shop"><application><activity android:name=".MainActivity"><intent-filter><category android:name="android.intent.category.LAUNCHER"/></intent-filter></activity></application></manifest>\n',
    'droid/app/src/main/res/navigation/nav.xml': '<navigation xmlns:android="x" xmlns:app="y" android:id="@+id/nav" app:startDestination="@id/list"><fragment android:id="@+id/list" android:name="com.example.shop.ListFragment"><action android:id="@+id/open" app:destination="@id/detail"/></fragment><fragment android:id="@+id/detail" android:name="com.example.shop.DetailFragment"/></navigation>\n',
    'ios/App/Main.storyboard': '<document><scenes><scene><objects><viewController id="a1" customClass="InboxViewController" storyboardIdentifier="Inbox"/></objects></scene></scenes></document>\n',
    'ios/App/InboxViewController.swift': 'import UIKit\nclass InboxViewController: UIViewController {}\nclass DetailViewController: UIViewController {}\n',
  });
  const rn = RN.detect(path.join(root, 'rn'));
  assert.deepEqual(rn.screens.map((s) => [s.name, s.gate]).sort(), [['Home', 'signed-in'], ['Login', 'signed-out']]);
  assert.deepEqual(rn.edges.map((e) => [e.fromFile, e.to]), [['app/Login.tsx', 'Home']]);
  const ex = EXPO.detect(path.join(root, 'ex'));
  assert.deepEqual(ex.roots, ['app/routes'], 'the shallowest _layout is the root, not app/');
  assert.deepEqual(ex.screens.map((s) => [s.route, s.gate]).sort(), [['/', 'signed-in'], ['/sign-in', null]]);
  const st = SANITY.detect(path.join(root, 'studio')).studios[0];
  assert.deepEqual([st.tools.map((t) => t.name), st.pageKinds.map((k) => k.name)], [['structure'], ['post']]);
  assert.deepEqual(DISPATCH.detect(path.join(root, 'site')).dispatchers[0].screens.map((k) => k.type), ['post', 'shelf', 'club']);
  assert.deepEqual(FLUTTER.detect(path.join(root, 'fl')).screens.map((s) => s.route), ['/', '/settings']);
  const droid = ANDROID.detect(path.join(root, 'droid'));
  assert.deepEqual(droid.screens.map((s) => s.name).sort(), ['MainActivity', 'detail', 'list']);
  assert.deepEqual(droid.edges.map((e) => [e.from, e.to]), [['list', 'detail']]);
  assert.deepEqual(IOS.detect(path.join(root, 'ios')).screens.map((s) => s.name).sort(), ['DetailViewController', 'InboxViewController']);
  // the orchestrator: which detectors ran, and hints in Floorplan's shape with pseudo URLs for app screens
  const found = screens.detect(root, ['droid', 'ex', 'fl', 'ios', 'rn', 'site', 'studio']);
  const fw = (f) => found.hints.filter((h) => h.fw === f).map((h) => h.url).sort();
  assert.deepEqual(fw('react-navigation'), ['/(Stack)/Home', '/(Stack)/Login']);
  assert.deepEqual(fw('expo-router'), ['/', '/sign-in']);
  assert.deepEqual(fw('sanity-tool'), ['/studio/structure']);
  assert.deepEqual(fw('dispatch'), ['/(club)/*', '/(post)/*', '/(shelf)/*']);
  assert.deepEqual(found.expoRoots.get('ex'), ['ex/app/routes']);
  assert.ok(found.rnRepos.has('rn'));
  assert.ok(found.hints.every((h) => !h.url.includes('#')), 'pseudo URLs survive Floorplan\'s normalizeUrl');
});

test("each detector stops reading at its time limit and says so", async () => {
  const text = await import('./coderhelm/lib/text.mjs');
  const root = tree({ 'a/x.ts': 'x', 'a/y.ts': 'y' });
  text.startClock(-1);
  assert.equal(text.read(root, 'a/x.ts'), null);
  assert.deepEqual(text.listFiles(root), []);
  assert.equal(text.stopClock(), true);
  assert.equal(text.read(root, 'a/x.ts'), 'x');
});

// ── Screens a dynamic route dispatches to by type ─────────────────────────

const only = (r, file) => r.dispatchers.find((d) => d.file === file) || assert.fail(`no dispatcher in ${file}: ${r.dispatchers.map((d) => d.file)}`);
const byType = (d) => Object.fromEntries(d.screens.map((s) => [s.type, s]));

test('dispatch: an object map in a catch-all, its renderers followed through imports, barrels, namespaces and lazy imports', () => {
  const root = tree({
    'app/[...path]/page.tsx': [
      "import { resolveAddress } from '../../lib/resolve';",
      "import { ParcelRenderer } from '../../lib/renderers';",
      "import * as R from '../../lib/more';",
      "import dynamic from 'next/dynamic';",
      "const Gallery = dynamic(() => import('../../components/Gallery'));",
      "const views = {",
      "  parcel: ParcelRenderer,",
      "  'fernway-office': R.FernwayOfficeView,",
      "  gallery: Gallery,",
      "  notice: (p) => <Notice {...p} />,",
      "} satisfies Record<ViewType, unknown>;",
      "function Notice() { return null; }",
      "export default async function Page({ params }) {",
      "  const hit = await resolveAddress(params.path);",
      "  const View = views[hit.type];",
      "  return <View hit={hit} />;",
      "}",
    ].join('\n'),
    'lib/resolve.ts': "export async function resolveAddress(parts) { return { type: 'parcel' }; }\n",
    'lib/renderers.ts': "export { ParcelRenderer } from './parcel/ParcelRenderer';\nexport * from './office';\n",
    'lib/parcel/ParcelRenderer.tsx': "\n\nexport function ParcelRenderer() {\n  return <p>parcel</p>;\n}\n",
    'lib/office.tsx': 'export const FernwayOfficeView = () => null;\n',
    'lib/more.ts': "export { FernwayOfficeView } from './office';\n",
    'components/Gallery.tsx': '\nexport default function Gallery() { return null; }\n',
  });
  const d = only(DISPATCH.detect(root), 'app/[...path]/page.tsx');
  assert.equal(d.route, '/*');
  const t = byType(d);
  assert.deepEqual(Object.keys(t).sort(), ['fernway-office', 'gallery', 'notice', 'parcel']);
  assert.deepEqual([t.parcel.file, t.parcel.line, t.parcel.renderer, t.parcel.name], ['lib/parcel/ParcelRenderer.tsx', 3, 'ParcelRenderer', 'Parcel page']);
  assert.deepEqual([t['fernway-office'].file, t['fernway-office'].renderer, t['fernway-office'].name], ['lib/office.tsx', 'FernwayOfficeView', 'Fernway office']);
  assert.deepEqual([t.gallery.file, t.gallery.line, t.gallery.renderer], ['components/Gallery.tsx', 2, 'Gallery']);
  assert.deepEqual([t.notice.file, t.notice.renderer], ['app/[...path]/page.tsx', 'Notice']);
  // with no URL in the code, the catch-all's own pattern with the type named
  assert.equal(t.parcel.url, '/(parcel)/*');
  assert.equal(t.parcel.urlFrom, null);
  assert.deepEqual([t.parcel.table.file, t.parcel.table.how], ['app/[...path]/page.tsx', 'object']);
});

test('dispatch: a switch on the type (with fall-through cases) and an if chain, in a component the route renders', () => {
  const root = tree({
    'pages/[...slug].tsx': "import { Router } from '../components/Router';\nexport default function P(props) { return <Router {...props} />; }\n",
    'components/Router.tsx': [
      "import { Shelf } from './Shelf';",
      "import { Brand, BrandList } from './Brand';",
      "export function Router({ entry }) {",
      "  switch (entry.kind) {",
      "    case 'shelf':",
      "      return <Shelf entry={entry} />;",
      "    case 'brand':",
      "    case 'writer':",
      "      return <Brand entry={entry} />;",
      "    case KINDS.BRAND_LIST: {",
      "      return <BrandList />;",
      "    }",
      "    default:",
      "      return null;",
      "  }",
      "}",
      "const KINDS = { BRAND_LIST: 'brand-list' };",
    ].join('\n'),
    'components/Shelf.tsx': 'export function Shelf() { return null; }\n',
    'components/Brand.tsx': 'export function Brand() { return null; }\nexport function BrandList() { return null; }\n',
    'routes/$.tsx': "import { Lamp } from '../ui/Lamp';\nimport { Poster } from '../ui/Poster';\nexport default function Splat({ data }) {\n  if (data.template === 'lamp') return <Lamp />;\n  if (data.template === 'poster') {\n    return <Poster />;\n  }\n  return null;\n}\n",
    'ui/Lamp.tsx': 'export function Lamp() { return null; }\n',
    'ui/Poster.tsx': 'export function Poster() { return null; }\n',
    'src/routes/charts/[...rest]/+page.svelte': "<script>\n  import Chart from '$lib/Chart.svelte';\n  import Legend from '$lib/Legend.svelte';\n  export let data;\n  const parts = { chart: Chart, legend: Legend, key: Legend };\n</script>\n<svelte:component this={parts[data.type]} />\n",
  });
  const r = DISPATCH.detect(root);
  const sw = byType(only(r, 'pages/[...slug].tsx'));
  assert.deepEqual(Object.keys(sw).sort(), ['brand', 'brand-list', 'shelf', 'writer']);
  assert.deepEqual([sw.shelf.file, sw.shelf.renderer, sw.shelf.table.how], ['components/Shelf.tsx', 'Shelf', 'switch']);
  // two types one renderer draws are named by their types
  assert.deepEqual([sw.brand.name, sw.writer.name, sw.brand.renderer], ['Brand page', 'Writer page', 'Brand']);
  assert.equal(sw['brand-list'].name, 'Brand list');
  // Remix / React Router flat routes: the splat
  const ifs = only(r, 'routes/$.tsx');
  assert.equal(ifs.route, '/*');
  assert.deepEqual(ifs.screens.map((s) => [s.type, s.file, s.table.how]), [['lamp', 'ui/Lamp.tsx', 'if'], ['poster', 'ui/Poster.tsx', 'if']]);
  // SvelteKit: the route's own base stays in front of the type
  const sk = only(r, 'src/routes/charts/[...rest]/+page.svelte');
  assert.equal(sk.route, '/charts/*');
  assert.deepEqual(sk.screens.map((s) => s.url).sort(), ['/charts/(chart)/*', '/charts/(key)/*', '/charts/(legend)/*']);
});

test('dispatch: the URL each type gets, read from the resolver, a path table, a slug builder and a prefix table', () => {
  const root = tree({
    'app/[[...slug]]/page.tsx': "import { find } from '../../lib/find';\nimport { Shelf, Club, Event, Join, Pay, Story } from '../../lib/views';\nconst views = { shelf: Shelf, club: Club, event: Event, join: Join, pay: Pay, story: Story };\nexport default async function P({ params }) { const m = await find(params.slug); const V = views[m.type]; return <V />; }\n",
    'lib/views.tsx': ['Shelf', 'Club', 'Event', 'Join', 'Pay', 'Story'].map((n) => `export function ${n}() { return null; }`).join('\n') + '\n',
    'lib/find.ts': [
      "import { pathFor } from './paths';",
      "import { PREFIXES } from './prefixes';",
      "const CLUBS = ['north', 'south'];",
      "export async function find(parts) {",
      "  if (parts.length === 2 && parts[0] === 'accounts' && parts[1] === 'new') {",
      "    return { type: 'join' };",
      "  }",
      "  if (parts.length === 3 && CLUBS.includes(parts[0]) && parts[1] === 'pay') {",
      "    if (await open(parts[2])) return 'pay';",
      "  }",
      "  return lookup(parts);",
      "}",
    ].join('\n'),
    'lib/paths.ts': "export function pathFor(doc) {\n  switch (doc.type) {\n    case 'shelf':\n      return `/shelves/${doc.number}`;\n    case 'event':\n      return `/events/${doc.slug}`;\n  }\n}\n",
    'lib/prefixes.ts': "export const PREFIXES = {\n  story: '/stories',\n  club: '/clubs',\n};\n",
  });
  const t = byType(only(DISPATCH.detect(root), 'app/[[...slug]]/page.tsx'));
  assert.deepEqual([t.join.url, t.join.urlFrom.how, t.join.urlFrom.file, t.join.urlFrom.line], ['/accounts/new', 'resolver', 'lib/find.ts', 5]);
  assert.equal(t.pay.url, '/:club/pay/:segment3');
  assert.deepEqual([t.shelf.url, t.shelf.urlFrom.how], ['/shelves/:number', 'path builder']);
  assert.equal(t.event.url, '/events/:slug');
  assert.deepEqual([t.story.url, t.story.urlFrom.how], ['/stories/*', 'prefix']);
  assert.equal(t.club.url, '/clubs/*');
});

test('dispatch: the pieces on their own (route files, plain names, URL rules)', () => {
  assert.deepEqual(DISPATCH.routeOf('web/app/[locale]/[...slug]/page.tsx'), { url: '/:locale/*', base: '/:locale', last: '*' });
  assert.deepEqual(DISPATCH.routeOf('web/app/(site)/docs/[slug]/page.mdx'), { url: '/docs/:slug', base: '/docs', last: ':slug' });
  assert.deepEqual(DISPATCH.routeOf('web/pages/guides/[...slug].vue'), { url: '/guides/*', base: '/guides', last: '*' });
  assert.deepEqual(DISPATCH.routeOf('src/pages/[...path].astro'), { url: '/*', base: '', last: '*' });
  assert.deepEqual(DISPATCH.routeOf('app/routes/docs.$.tsx'), { url: '/docs/*', base: '/docs', last: '*' });
  assert.deepEqual(DISPATCH.routeOf('app/routes/parcels.$parcelId.tsx'), { url: '/parcels/:parcelId', base: '/parcels', last: ':parcelId' });
  assert.equal(DISPATCH.routeOf('web/app/about/page.tsx'), null, 'a static route dispatches nothing');
  assert.equal(DISPATCH.routeOf('web/app/[...slug]/layout.tsx'), null);
  assert.equal(DISPATCH.routeOf('web/app/api/[...route]/route.ts'), null);
  assert.equal(DISPATCH.plainName('GiftCardCheckoutRenderer'), 'Gift card checkout');
  assert.equal(DISPATCH.plainName('ShelfRenderer'), 'Shelf page');
  assert.equal(DISPATCH.plainName('ShelvesIndexRenderer'), 'Shelves list');
  assert.equal(DISPATCH.plainName('PageRenderer'), 'Content page');
  assert.equal(DISPATCH.plainName('reading-course-index', { fromType: true }), 'Reading course list');
  assert.equal(DISPATCH.segPattern(["slug.startsWith('/news/')"]), '/news/*');
  assert.equal(DISPATCH.segPattern(["parts[0] === 'a' && parts.length >= 2"]), '/a/:segment2/*');
  assert.equal(DISPATCH.segPattern(['user.isAdmin']), null);
  assert.equal(DISPATCH.pathPattern('/clubs/${club.slug}/events/${id}', false), '/clubs/:slug/events/:id');
});

test('dispatch: a route the map already has from a router config (React Router, Vue Router) dispatches too, and blocks are not screens', () => {
  const root = tree({
    'src/AppRoutes.tsx': "import { ContentPage } from './ContentPage';\nexport const routes = [{ path: '/help/*', element: <ContentPage /> }];\n",
    'src/ContentPage.tsx': "import { Faq } from './Faq';\nimport { Guide } from './Guide';\nimport { Hero, Banner, Cards } from './blocks';\nconst pageTypes = { faq: Faq, guide: Guide };\nconst blockMap = { hero: Hero, banner: Banner, cards: Cards };\nexport function ContentPage({ doc }) {\n  const P = pageTypes[doc.type];\n  return <P>{doc.blocks.map((b) => { const B = blockMap[b.blockType]; return <B />; })}</P>;\n}\n",
    'src/Faq.tsx': 'export const Faq = () => null;\n',
    'src/Guide.tsx': 'export const Guide = () => null;\n',
    'src/blocks.tsx': 'export const Hero = () => null;\nexport const Banner = () => null;\nexport const Cards = () => null;\n',
  });
  assert.deepEqual(DISPATCH.detect(root).dispatchers, [], 'no file-based route here');
  const d = only(DISPATCH.detect(root, { routes: [{ file: 'src/ContentPage.tsx', url: '/help/*' }] }), 'src/ContentPage.tsx');
  assert.deepEqual(d.screens.map((s) => [s.type, s.url, s.file]), [['faq', '/help/(faq)/*', 'src/Faq.tsx'], ['guide', '/help/(guide)/*', 'src/Guide.tsx']]);
  assert.deepEqual(d.sections.map((s) => s.type), ['hero', 'banner', 'cards']);
});

test('dispatch: a catch-all over 32 types is 32 screens on the map, each its own renderer, URL and parts', () => {
  const types = Array.from({ length: 32 }, (_, i) => `kind-${String.fromCharCode(97 + (i % 26))}${i >= 26 ? i : ''}`);
  const comp = (t) => t.replace(/(^|-)(\w)/g, (_, __, c) => c.toUpperCase()) + 'Renderer';
  const files = {
    'web/package.json': JSON.stringify({ dependencies: { next: '14.2.5', react: '18.3.1' } }),
    'web/app/[...slug]/page.tsx': `import { resolve } from '../../lib/resolve';\nimport { ${types.map(comp).join(', ')} } from '../../lib/renderers';\nconst renderers = {\n${types.map((t) => `  '${t}': ${comp(t)},`).join('\n')}\n};\nexport default async function P({ params }) { const m = await resolve(params.slug); const R = renderers[m.type]; return <R />; }\n`,
    'web/lib/resolve.ts': "export async function resolve(parts) {\n  if (parts.length === 1 && parts[0] === 'first') return 'kind-a';\n  return null;\n}\n",
    'web/lib/renderers.tsx': types.map((t, i) => `import { Part${i} } from '../components/Part${i}';\nexport function ${comp(t)}() {\n  return <Part${i} />;\n}\n`).join(''),
  };
  types.forEach((_, i) => { files[`web/components/Part${i}.tsx`] = `export function Part${i}() { return null; }\n`; });
  const root = tree(files);
  const found = screens.detect(root, ['web']);
  const hints = found.hints.filter((h) => h.fw === 'dispatch');
  assert.equal(hints.length, 32);
  // merged into a map the way the driver does it: each is a screen, and what is behind it is its own renderer's code
  const graph = {
    files: [
      { p: 'web/app/[...slug]/page.tsx', n: 'web' }, { p: 'web/lib/resolve.ts', n: 'web' },
      { p: 'web/lib/renderers.tsx', n: 'web', s: types.map((t, i) => [comp(t), 'function', 1 + i * 4]) },
      ...types.map((_, i) => ({ p: `web/components/Part${i}.tsx`, n: 'web' })),
    ],
    nodes: [{ id: 'web', kind: 'ui', label: 'Web' }],
    links: types.map((_, i) => ({ a: 'f:web/lib/renderers.tsx', b: `f:web/components/Part${i}.tsx`, k: 'import', names: [`Part${i}`] })),
    routes: [],
    screens: [{ id: 'screen:web:/*', url: '/*', file: 'web/app/[...slug]/page.tsx', app: 'web', fw: 'next-app', name: 'Page', behind: [] }],
  };
  const m = screens.mergeScreens({ graph, scan: { files: [] }, root, found });
  assert.equal(m.added, 32);
  const added = graph.screens.filter((s) => s.fw === 'dispatch');
  assert.equal(new Set(added.map((s) => s.id)).size, 32);
  assert.equal(new Set(added.map((s) => s.name)).size, 32);
  const first = added.find((s) => s.nav.type === 'kind-a');
  assert.deepEqual([first.url, first.kind, first.file, first.nav.route, first.nav.renderer], ['/first', 'screen', 'web/lib/renderers.tsx', '/first', 'KindARenderer']);
  assert.deepEqual(first.nav.evidence.map((e) => [e.file, e.line]), [['web/lib/renderers.tsx', 2], ['web/app/[...slug]/page.tsx', 4], ['web/lib/resolve.ts', 2]]);
  assert.deepEqual(first.behind.map((b) => b.id), ['s:web/lib/renderers.tsx#0', 'f:web/components/Part0.tsx', 'f:web/app/[...slug]/page.tsx']);
  const last = added.find((s) => s.nav.type === types[31]);
  assert.deepEqual(last.behind.map((b) => b.id), ['s:web/lib/renderers.tsx#31', 'f:web/components/Part31.tsx', 'f:web/app/[...slug]/page.tsx']);
  assert.equal(last.url, `/(${types[31]})/*`);
});

test('outside services: the code that makes the client comes before manifests and env files, so it gets the link', () => {
  // more manifest and env lines than the 12 places kept, all sorted before the code by path
  const env = Array.from({ length: 14 }, (_, i) => `CONTENTFUL_KEY_${String.fromCharCode(65 + i)}=x`).join('\n');
  const root = tree({
    'site/package.json': JSON.stringify({ dependencies: { contentful: '10.15.0' } }),
    'site/.env.example': env + '\n',
    'site/src/cms/client.ts': "import { createClient } from 'contentful';\nexport const cms = createClient({ space: 'a', accessToken: 'b' });\n",
    'site/src/cms/types.ts': "import type { Entry } from 'contentful';\nexport type Doc = Entry;\n",
  });
  const { services } = findServices(root, ['site']);
  const files = services.contentful.evidence.map((e) => e.file);
  assert.equal(files.length, 12);
  assert.deepEqual(files.slice(0, 2), ['site/src/cms/client.ts', 'site/src/cms/types.ts']);
});

test('dispatch: each type names the resolver function that loads it, and icons a switch picks are not pages', () => {
  const root = tree({
    'web/app/[...slug]/page.tsx': `import { resolve } from '../../lib/resolve';
import { ParkView, LakeView, TrailView } from '../../lib/views';
const views = { park: ParkView, lake: LakeView, trail: TrailView };
export default async function P({ params }) { const doc = await resolve(params.slug); const V = views[doc.kind]; return <V doc={doc} />; }
`,
    'web/lib/views.tsx': 'export function ParkView() { return null; }\nexport function LakeView() { return null; }\nexport function TrailView() { return null; }\n',
    'web/lib/resolve.ts': `export const KINDS = { PARK: 'park', LAKE: 'lake' } as const;
const fetchPark = async (slug) => ({ kind: KINDS.PARK, slug });
const fetchLake = async (slug) => ({ kind: KINDS.LAKE, slug });
const fetchTrail = async (slug) => ({ kind: 'trail', slug });
// keyed by the content store's own names, not the views'
const FETCHERS = { parkPage: fetchPark, lakeDoc: fetchLake, trail: fetchTrail };
export async function resolve(parts) { const docType = parts[0]; return FETCHERS[docType](parts.join('/')); }
`,
    'web/components/SkyBadge.tsx': `import { SunIcon, MoonIcon } from './icons';
export function SkyBadge({ type }) {
  switch (type) {
    case 'day':
      return <SunIcon />;
    case 'night':
      return <MoonIcon />;
  }
}
`,
    'web/components/icons.tsx': 'export const SunIcon = () => null;\nexport const MoonIcon = () => null;\n',
  });
  const d = only(DISPATCH.detect(root), 'web/app/[...slug]/page.tsx');
  assert.deepEqual(d.screens.map((k) => [k.type, k.renderer, k.loader?.symbol, k.loader?.file]), [
    ['park', 'ParkView', 'fetchPark', 'web/lib/resolve.ts'],
    ['lake', 'LakeView', 'fetchLake', 'web/lib/resolve.ts'],
    ['trail', 'TrailView', 'fetchTrail', 'web/lib/resolve.ts'],
  ]);
  assert.deepEqual(d.screens[0].loader, { file: 'web/lib/resolve.ts', line: 2, symbol: 'fetchPark', table: { file: 'web/lib/resolve.ts', line: 6 } });
  const icons = DISPATCH.detect(tree({ 'web/app/sky/[time]/page.tsx': "import { SkyBadge } from '../../../components/SkyBadge';\nexport default function P({ params }) { return <SkyBadge type={params.time} />; }\n", 'web/components/SkyBadge.tsx': 'import { SunIcon, MoonIcon } from "./icons";\nexport function SkyBadge({ type }) {\n  switch (type) {\n    case "day":\n      return <SunIcon />;\n    case "night":\n      return <MoonIcon />;\n  }\n}\n', 'web/components/icons.tsx': 'export const SunIcon = () => null;\nexport const MoonIcon = () => null;\n' }));
  assert.deepEqual(icons.dispatchers.flatMap((x) => x.screens), []);
});
