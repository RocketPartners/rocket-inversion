## Unreleased

## [0.3.28 - 12/16/26]
- LIFT-3904: Remove unused bcprov-jdk15on (also excluded from java-jwt) and commons-httpclient, upgrade c3p0 and mchange-commons-java, force commons-beanutils 1.11.0 to clear Orca CVEs

## [0.3.27 - 04/27/26]
- LIFT-2453: Restore async (fire-and-forget) Firehose client to fix Tomcat thread blocking causing player disconnections

## [0.3.26 - 03/30/26]
- LIFT-1807: Upgrade RDS IAM auth token generation to AWS SDK v2

## [0.3.25 - 03/30/26]
- LIFT-1806: Upgrade Firehose to AWS SDK v2

## [0.3.24 - 03/17/26]
- LIFT-1805: AWS DydnamoDB SDK V2 Upgrade
- LIFT-1804: fix etag capitalization from s3 sdk v2 upgrade

## [0.3.23 - 02/27/26]
- LIFT-1804: aws s3 sdk v2

## [0.3.22 - 12/15/25]
- LIFT-1230: Support ``maxIdleTimeExcessConnections`` configuration for c3p0

## [0.3.21 - 4/28/25]
- LIFTBAU-3259: support integration with Spring Boot 3

## [0.3.20 - 3/26/25]
- LIFTBAU-3016: Use SqlDB catalog name, if provided, on initial DB load

## [0.3.19 - 3/20/25]
- LIFTBAU-3239: Re-add ComboPooledDataSource for non-IAM RDS connections
