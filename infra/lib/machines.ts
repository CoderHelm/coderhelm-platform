/**
 * Cloud machines: what a person gets when they take over a cloud run
 * (`common::machine`). Off everywhere unless `integrations.machines` is on;
 * without it no resource, permission or variable of this file exists, and
 * nothing is offered.
 *
 * What an install gets: one image per machine size, built by AWS in the
 * install's own account from `infra/machine/` (CoderHelm's files only), a
 * role only that build uses, and its log group. The worker may start, look
 * at, pause and end machines of these images; the gateway may look at one
 * and get a token for it. Neither may hand a machine a role, and none is
 * ever given one, so nothing in a machine finds AWS keys.
 */
import * as cdk from "aws-cdk-lib";
import * as iam from "aws-cdk-lib/aws-iam";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as logs from "aws-cdk-lib/aws-logs";
import * as s3assets from "aws-cdk-lib/aws-s3-assets";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ResolvedConfig } from "./config";
import { repoPath } from "./paths";

/** The sizes of `common::machine::Size` and the memory each always has. */
export const MACHINE_SIZES: Record<string, number> = { small: 2048, medium: 4096, large: 8192 };
/** AWS's own base for machine images, and the version ours are built on. */
const BASE_VERSION = "4";
/** The port of the image's hooks (`common::machine::HOOK_PORT`). */
const HOOK_PORT = 7680;

const imageName = (cfg: ResolvedConfig, size: string) => `${cfg.prefix}-machine-${size}`;
const connector = (stack: cdk.Stack, name: string) => `arn:aws:lambda:${stack.region}:aws:network-connector:aws-network-connector:${name}`;

/** The folder the image is built from: ours, the network limit's proxy, and the live view's program. */
function imageFolder(): string {
  const live = process.env.MACHINE_LIVE_BIN;
  if (!live) throw new Error("integrations.machines needs MACHINE_LIVE_BIN, the live view's program (coderhelm-live, x86-64 Linux)");
  const head = fs.readFileSync(live).subarray(0, 20);
  // An ELF file for x86-64: another kind would only fail in the first machine.
  if (head.subarray(1, 4).toString() !== "ELF" || head[18] !== 0x3e) throw new Error(`MACHINE_LIVE_BIN is not an x86-64 Linux program: ${live}`);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "chmachine-"));
  for (const f of ["Dockerfile", "boot.py"]) fs.copyFileSync(repoPath(`infra/machine/${f}`), path.join(dir, f));
  fs.copyFileSync(repoPath("services/common/src/agent_policy/egress_proxy.py"), path.join(dir, "egress_proxy.py"));
  fs.copyFileSync(live, path.join(dir, "coderhelm-live"));
  return dir;
}

/** The images, in the worker's stack. */
export function machineImages(stack: cdk.Stack, cfg: ResolvedConfig): void {
  if (!cfg.integrations.machines) return;
  const code = new s3assets.Asset(stack, "MachineImageCode", { path: imageFolder() });
  const logGroup = new logs.LogGroup(stack, "MachineImageLogs", {
    logGroupName: `/${cfg.prefix}/machine-images`,
    retention: logs.RetentionDays.ONE_WEEK,
    removalPolicy: cdk.RemovalPolicy.DESTROY,
  });
  // Only AWS's image build uses it, for this account's images: it reads the
  // one file above and writes the build's log. No machine ever has it.
  const role = new iam.Role(stack, "MachineImageRole", {
    roleName: `${cfg.prefix}-machine-images`,
    assumedBy: new iam.ServicePrincipal("lambda.amazonaws.com", { conditions: { StringEquals: { "aws:SourceAccount": stack.account } } }),
  });
  const grant = new iam.Policy(stack, "MachineImagePolicy", {
    roles: [role],
    statements: [
      new iam.PolicyStatement({ actions: ["s3:GetObject"], resources: [`arn:aws:s3:::${code.s3BucketName}/${code.s3ObjectKey}`] }),
      new iam.PolicyStatement({ actions: ["logs:CreateLogStream", "logs:PutLogEvents"], resources: [logGroup.logGroupArn] }),
    ],
  });
  for (const [size, memory] of Object.entries(MACHINE_SIZES)) {
    const image = new lambda.CfnMicrovmImage(stack, `MachineImage${size[0].toUpperCase()}${size.slice(1)}`, {
      name: imageName(cfg, size),
      description: `CoderHelm: a ${size} machine for a cloud run a person takes over`,
      baseImageArn: `arn:aws:lambda:${stack.region}:aws:microvm-image:al2023-1`,
      baseImageVersion: BASE_VERSION,
      buildRoleArn: role.roleArn,
      codeArtifact: { uri: code.s3ObjectUrl },
      cpuConfigurations: [{ architecture: "X86_64" }],
      resources: [{ minimumMemoryInMiB: memory }],
      egressNetworkConnectors: [connector(stack, "INTERNET_EGRESS")],
      additionalOsCapabilities: [],
      environmentVariables: [],
      logging: { cloudWatch: { logGroup: logGroup.logGroupName } },
      hooks: {
        port: HOOK_PORT,
        microvmHooks: { run: "ENABLED", runTimeoutInSeconds: 30, resume: "ENABLED", resumeTimeoutInSeconds: 30, suspend: "ENABLED", suspendTimeoutInSeconds: 30 },
        microvmImageHooks: { ready: "ENABLED", readyTimeoutInSeconds: 600 },
      },
    });
    image.node.addDependency(grant);
  }
}

/** What a service may do with machines: `runs` starts, pauses and ends them; without it, only a look and a token. */
export function useMachines(fn: lambda.Function, cfg: ResolvedConfig, use: { runs: boolean }): void {
  if (!cfg.integrations.machines) return;
  const stack = cdk.Stack.of(fn);
  const images = `arn:aws:lambda:${stack.region}:${stack.account}:microvm-image:${cfg.prefix}-machine-`;
  fn.addEnvironment("MACHINE_IMAGES", images);
  fn.addToRolePolicy(
    new iam.PolicyStatement({
      actions: ["lambda:GetMicrovm", "lambda:CreateMicrovmAuthToken", ...(use.runs ? ["lambda:RunMicrovm", "lambda:SuspendMicrovm", "lambda:ResumeMicrovm", "lambda:TerminateMicrovm"] : [])],
      resources: Object.keys(MACHINE_SIZES).map((s) => `${images}${s}`),
    })
  );
  // AWS checks this one against no resource; it only lets a start name AWS's
  // own ways in and out (`common::machine::aws::connector`).
  if (use.runs) fn.addToRolePolicy(new iam.PolicyStatement({ actions: ["lambda:PassNetworkConnector"], resources: ["*"] }));
}
