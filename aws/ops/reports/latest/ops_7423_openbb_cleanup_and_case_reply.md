# ops 7423 - delete OPENBB keys, terminate 2 old servers, reply on case 179695706500222

**Status:** failure  
**Duration:** 1.3s  
**Finished:** 2026-12-11T04:48:45+00:00  

## Log
## 1-2. OPENBB access keys

- `04:48:44` before: [('AKIA4PMRPTXHEXISCQWI', 'Inactive'), ('...GCWU', 'Active')]
- `04:48:44` deleted AKIA4PMRPTXHEXISCQWI
- `04:48:44` ...GCWU last used 2026-02-20 19:42:00+00:00 lambda
- `04:48:44` deleted ...GCWU
- `04:48:44` after (read back): 0 keys on OPENBB
- `04:48:44` ✅ both OPENBB access keys deleted
## 3. Two stopped servers from May 2025

- `04:48:44` web server | ...0fed84 | t2.micro | state stopped | launched 2025-05-08 13:33:50+00:00 | AMI ami-0f88e80871fd81e91 | key ec2-mongodb-access | volumes [('6ce3ea', True)] ['8GB gp3'] | public ip ?
- `04:48:44` OpenBB Server | ...77cee8 | t2.micro | state stopped | launched 2025-05-22 16:37:39+00:00 | AMI ami-084568db4383264d4 | key openbb-key | volumes [('83cdf1', True)] ['8GB gp3'] | public ip ?
- `04:48:45` ✗ servers: An error occurred (UnauthorizedOperation) when calling the TerminateInstances operation: You are not authorized to perform this operation. User: arn:aws:iam::857687956942:user/github-actions-justhodl is not authorized to perform: ec2:TerminateInstances on resource: arn:aws:ec2:us-east-1:857687956942:instance/i-0a38d50ce030fed84 because no identity-based policy allows the ec2:TerminateInstances action. Go to https://us-east-1.console.aws.amazon.com/iam/home?region=us-east-1#/authorization-details/1opho31f8evs15tutp31s94x6 for complete details, or call the GetRequestAuthorizationDetails API with the following authorization id: 1opho31f8evs15tutp31s94x6. Encoded authorization failure message: DAlU-ZJ9ZJ25O8cz8nQXvjS_en0GdvOu8Ya4cPmXm4_-M8TM1yG1iyVCCTJpiC83etfxCWKvWjNPby1CYROcZG17AMDEbP6_swHMtUugcE4uLKJUrc7QNi0gBs-GlKQ8G6_D9ncu4crqKbO8S7FOasaM7i62GIdPYeackR_6F48W43WSCKwausO4m5YUn8jOcSJZ5mSQTFM4Jo5Rv6Nju5kkacy37kozFmsl2WUGG81MS3LLN15vyJITF3sjKpf0WEb63j6EGYXLoX271IYhj_-eYjckMjkov1J5I1LgJ38Pkvg86QudEaIhBU2IiUPTeE31fQ7pL2THbeu51au011Z5GBJJJ0n63EYn37tCuCZ1bLvpTl_35R_LjPpxtgQwafnRkGijTe9pWnD9VljObQv-EAMcA4C7NKKHl-B-F1kXnn8Wu-w4ZqqpM83IL9X1VxAo5EkCvejuKvZ4hKWm-2FZTzFwp5EKUgptyiYIx6CJp2xVCSSI5lclcknoWv8APw1HCgcTeX2I4xh57eUzP7_K3DzQ5N0CWqOKk0fYr-vQStTzuQgg3t73cTvOjV8qaQoDDhQhCSTYDkzbALRiuSKAgKwRYx-s0rx_siYx_AqgkYbo7Vdz_rAO18F8T-X3UoRgDQcp1Vfd0Q7o6B1sYLmezl9s0fOcx3W9-yD_e2ibGvgSQH64bN9gLfMqZSizK-mPBBOnEn01vPvgV8p7a0zcujY5KHxCzauklrjg5cXD7d9xv4XJBgcm6riobU2fJxwzojwk4qIxFdhYjIglo7z74pvK4mmdxwO-zUzxbATdo261gwJBdp5Cnj8eqbg4ePn-1AB034B9KjzXVWoRFPeT7PHzVj2ktKpwsg-SQBLb
## 4. Reply on support case 179695706500222

- `04:48:45` ⚠ not sent: steps 1-3 did not all succeed ({'flagged': True, 'second': True, 'servers': False})
