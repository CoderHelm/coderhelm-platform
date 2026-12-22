/**
 * CloudFront in front of the API's own domain (split layout), so the
 * firewall can stand there: AWS WAF can't attach to an HTTP API.
 *
 * It forwards every request as it came: every method, the path, the query,
 * the cookies, every header and the body, byte for byte (webhook signatures
 * are over the raw body), and caches nothing. Only Host changes, to the API's
 * AWS name, which is how API Gateway finds the API.
 */
import * as cdk from "aws-cdk-lib";
import * as acm from "aws-cdk-lib/aws-certificatemanager";
import * as apigatewayv2 from "aws-cdk-lib/aws-apigatewayv2";
import * as cloudfront from "aws-cdk-lib/aws-cloudfront";
import * as origins from "aws-cdk-lib/aws-cloudfront-origins";
import { Construct } from "constructs";
import { ResolvedConfig } from "../config";
import { originKeyHeader } from "./front-door";

export interface ApiFrontProps {
  cfg: ResolvedConfig;
  httpApi: apigatewayv2.HttpApi;
  /** The API domain's certificate (us-east-1). */
  certificate: acm.ICertificate;
  domainName: string;
  webAclArn?: string;
}

export class ApiFront extends Construct {
  readonly distribution: cloudfront.Distribution;

  constructor(scope: Construct, id: string, props: ApiFrontProps) {
    super(scope, id);
    const stack = cdk.Stack.of(this);
    this.distribution = new cloudfront.Distribution(this, "Distribution", {
      comment: `${props.cfg.prefix} API`,
      domainNames: [props.domainName],
      certificate: props.certificate,
      webAclId: props.webAclArn,
      httpVersion: cloudfront.HttpVersion.HTTP2_AND_3,
      // What API Gateway's custom domain takes today, so no client is turned away by the move.
      minimumProtocolVersion: cloudfront.SecurityPolicyProtocol.TLS_V1_2_2021,
      defaultBehavior: {
        origin: new origins.HttpOrigin(`${props.httpApi.apiId}.execute-api.${stack.region}.${stack.urlSuffix}`, {
          protocolPolicy: cloudfront.OriginProtocolPolicy.HTTPS_ONLY,
          originSslProtocols: [cloudfront.OriginSslPolicy.TLS_V1_2],
          // Longer than API Gateway's own 30 seconds: its 504 reaches the caller, not CloudFront's.
          readTimeout: cdk.Duration.seconds(35),
          keepaliveTimeout: cdk.Duration.seconds(60),
          customHeaders: originKeyHeader(this, props.cfg),
        }),
        viewerProtocolPolicy: cloudfront.ViewerProtocolPolicy.HTTPS_ONLY,
        allowedMethods: cloudfront.AllowedMethods.ALLOW_ALL,
        cachePolicy: cloudfront.CachePolicy.CACHING_DISABLED,
        originRequestPolicy: cloudfront.OriginRequestPolicy.ALL_VIEWER_EXCEPT_HOST_HEADER,
        compress: false,
      },
    });
    new cdk.CfnOutput(stack, "ApiFrontDomain", {
      value: this.distribution.distributionDomainName,
      description: "CloudFront in front of the API (scripts/edge-check.mjs checks it before the domain moves)",
    });
  }
}
