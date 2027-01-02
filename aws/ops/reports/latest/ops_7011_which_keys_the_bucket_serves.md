# 7011 - which keys the bucket serves to a stranger (read-only)

**Status:** success  
**Duration:** 2.3s  
**Finished:** 2026-11-28T15:57:57+00:00  

## Data

| map_is_public | private_candidates | public_patterns | raw_is_public |
|---|---|---|---|
| True | damodaran/derived/company-industry-us.map, damodaran/derived/company-industry-us.json.gz, damodaran/derived/company-industry-us | 40 | False |

## Log
- `15:57:55` PublicReadMergedV1: Allow, principal anyone, actions ['s3:GetObject'], 40 resources, condition null
- `15:57:55` JustHodlDenyDeleteBankedHistory: Deny, principal anyone, actions ['s3:DeleteObject', 's3:DeleteObjectVersion'], 4 resources, condition null
- `15:57:55` Audit20260909PrivatePersonalArtifacts: Deny, principal anyone, actions ['s3:GetObject', 's3:GetObjectVersion'], 128 resources, condition {"StringNotEquals": {"aws:PrincipalAccount": "857687956942"}}
- `15:57:55` Audit20260909ImmutableOriginalBackups: Deny, principal anyone, actions ['s3:GetObject', 's3:GetObjectVersion'], 1 resources, condition {"StringNotEquals": {"aws:PrincipalAccount": "857687956942"}}
- `15:57:55` Audit20260909PrivateDerivativeHistory: Deny, principal anyone, actions ['s3:GetObjectVersion'], 47 resources, condition {"StringNotEquals": {"aws:PrincipalAccount": "857687956942"}}
- `15:57:55` RequireIdentityForFactoryEvidence: Deny, principal anyone, actions ['s3:GetObject'], 3 resources, condition {"Null": {"aws:PrincipalArn": "true"}}
- `15:57:55` JustHodlRetiredRetailOperational20260920: Deny, principal anyone, actions ['s3:GetObject', 's3:GetObjectVersion'], 12 resources, condition {"StringNotEquals": {"aws:PrincipalAccount": "857687956942"}}
- `15:57:55` SnapshotCASv1: Deny, principal anyone, actions ['s3:PutObject'], 1 resources, condition {"Null": {"s3:if-match": "true", "s3:if-none-match": "true"}}
- `15:57:55` SnapshotHistoryCASv1: Deny, principal anyone, actions ['s3:PutObject'], 1 resources, condition {"Null": {"s3:if-none-match": "true"}}
- `15:57:55` SnapshotHistoryNoDeletev1: Deny, principal anyone, actions ['s3:DeleteObject', 's3:DeleteObjectVersion', 's3:ReplicateObject', 's3:ReplicateDelete'], 2 resources, condition null
- `15:57:55` DenyAbusiveScrapersByUserAgent: Deny, principal anyone, actions ['s3:GetObject'], 1 resources, condition {"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-InspectionTool*", "*GoogleOther*", "*AdsBo
## the public-read patterns

- `15:57:55` PublicReadMergedV1 (40), condition null:
- `15:57:55`   *.html
- `15:57:55`   *.json
- `15:57:55`   _health/*
- `15:57:55`   ai-prediction.json
- `15:57:55`   analytics/*
- `15:57:55`   archive/*
- `15:57:55`   bot/*
- `15:57:55`   cot/*
- `15:57:55`   crypto-intel.json
- `15:57:55`   data/*
- `15:57:55`   divergence/*
- `15:57:55`   edgar-insiders/*
- `15:57:55`   edge-data.json
- `15:57:55`   equity-critique/*
- `15:57:55`   equity-prewarm/*
- `15:57:55`   equity-research-history/*
- `15:57:55`   equity-research/*
- `15:57:55`   etf-flows/*
- `15:57:55`   flow-data.json
- `15:57:55`   health.html
- `15:57:55`   intel/*
- `15:57:55`   intelligence-report.json
- `15:57:55`   investor-debate/*
- `15:57:55`   khalid/*
- `15:57:55`   learning/*
- `15:57:55`   macro/*
- `15:57:55`   morning-brief.json
- `15:57:55`   opportunities/*
- `15:57:55`   options-flow.json
- `15:57:55`   portfolio/*
- `15:57:55`   regime/*
- `15:57:55`   repo-data.json
- `15:57:55`   reports/*
- `15:57:55`   risk/*
- `15:57:55`   screener/*
- `15:57:55`   secretary/*
- `15:57:55`   sentiment/*
- `15:57:55`   stock/*
- `15:57:55`   tools/*
- `15:57:55`   valuations.json
## each key against them

- `15:57:55` damodaran/derived/company-industry-us.json                 public-read by [('PublicReadMergedV1', ['*.json'])] | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` damodaran/raw/indname.xls                                  public-read by nothing | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` damodaran/raw/company-industry-us.json                     public-read by [('PublicReadMergedV1', ['*.json'])] | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` damodaran/derived/company-industry-us.map                  public-read by nothing | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` damodaran/derived/company-industry-us.json.gz              public-read by nothing | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` damodaran/derived/company-industry-us                      public-read by nothing | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` private/damodaran/company-industry-us.json                 public-read by [('PublicReadMergedV1', ['*.json'])] | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` internal/damodaran/company-industry-us.json                public-read by [('PublicReadMergedV1', ['*.json'])] | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` engine-only/damodaran/company-industry-us.json             public-read by [('PublicReadMergedV1', ['*.json'])] | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
- `15:57:55` data/warm/damodaran/manifest.json                          public-read by [('PublicReadMergedV1', ['data/*', '*.json'])] | refused by [('DenyAbusiveScrapersByUserAgent', 1, '{"StringLike": {"aws:UserAgent": ["*Lightpanda*", "*lightpanda*", "*Applebot*", "*applebot*", "*Googlebot*", "*Google-In')]
## asked from outside

- `15:57:56` damodaran/derived/company-industry-us.json         bucket 206 | data proxy 206 | site 404
- `15:57:56` damodaran/raw/indname.xls                          bucket 403 | data proxy 403 | site 404
- `15:57:56` damodaran/raw/ERPbymonth.xlsx                      bucket 403 | data proxy 403 | site 404
- `15:57:57` data/warm/damodaran/manifest.json                  bucket 206 | data proxy 206 | site 206
- `15:57:57` data/equity-risk-premium.json                      bucket 206 | data proxy 206 | site 206
- `15:57:57` public access block: {"BlockPublicAcls": false, "IgnorePublicAcls": false, "BlockPublicPolicy": false, "RestrictPublicBuckets": false}
- `15:57:57` ✅ read-only: nothing written, nothing invoked
