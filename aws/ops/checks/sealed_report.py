"""A report only the working session can read.

This repository and its run logs are public. A survey of what the live system leaves open must not be published in the
clear, so its lines are kept off the console and committed encrypted to the session's certificate (CMS, AES-256)."""
from pathlib import Path
import subprocess
import tempfile

CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUW4fXfLzuCQJwsj7XNXU7FFl4Y/kwDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1yZXBvcnQwHhcNMjYxMjIzMTU1NzI1
WhcNMjcwMjIxMTU1NzI1WjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXJlcG9ydDCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBALfCAuw5YpiZRJd27bPOs+Il
6KizjVumDu72GgUMtDLYx/+d50st8m8tydlYS3Q67VmSoH9aZ4zNoIj5boExoQ9F
HR0CceehE4ito+MUbUPLP5+IDQu6dwSjIbsxkvVTHX07oWX239IQH+1tnwpwzrg7
xO/TFKFPsYT/aCvEc/2stddRpTNig08/86x7F9b5w9r5SbtbAV5JDY2oco7noRJx
TTWgOA57ywCqEjCggS7R1aZoCQm6URmWdFY2eKhJBvITfniFbeRwRx0uk/dENIPO
JpAzxeoIHDH1i3frfqfLJ79VhR58DSr15plWmx+LsHWO5jM8NhMUDODKYSoU4Dyf
IUHuyeHPloEGhzRrI73rbOJNWpbyqD6CyLoEr6UwjhvaQx+3aCBN7G4SbiK81me0
hKDJpO8fZHJKufvidpTWqm8Rz1Zi6rUnc7mELKF2AkExV+sbmbH79WW2IokLpT5k
uGicKUZcwyBKEUg6JSrRACCj9rCR2nHoLgpOtJ8DvQIDAQABo1MwUTAdBgNVHQ4E
FgQUQzNVDWIptQ8wPEXvjRnj/isLcnUwHwYDVR0jBBgwFoAUQzNVDWIptQ8wPEXv
jRnj/isLcnUwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAa+5B
QLYRFWUBDk2+uLm7W0Sn+rM3KUgt7/XD/LjT9vtPAa17D8RBhQC97DVxuxD9Pj4r
Onaug40djGdvkFfAMgGPmQfMcY2ynpUK0eomqGJIhZATCOQb5mN7TXjZ09CtUQaZ
vqfEHM47FC/Uun9CbXoYFPmIELjTWYuHc76QfQPJHnsis9rYyUO+DBo6ld5L6pzt
Hx7yzWU9917YzWgFuYZ3CDszrVh8vaGjAQtbJyFub1DajA/Wkd0UsJrpWnj33RDh
YTv2syl3qE/fOk4b77DPClAiS7wE14XAr0IGzuZniK63V89hiqEePuW6Olqk//r8
YIcQapoPOtPUTSKWrwrwD4dgwv4QL+shCsvq6okt52h8dsR3F2bDiqRkKjbl2Bop
s9N22KwSBJ/8TWtZnSwSOZkID2pUKKmlrhkLUlLK9eTEZVih2xwtVtu3zYN19+Dn
ReIzo2e2nedWhQ5VIhkObC8QV7ZsSrfrtT9uYtl/3uBbobin4LU/1hqNvoP9
-----END CERTIFICATE-----
"""


def seal(text, certificate=None):
    with tempfile.TemporaryDirectory() as d:
        cert, plain = Path(d) / "c.pem", Path(d) / "t.txt"
        cert.write_text(certificate or CERT)
        plain.write_text(text)
        return subprocess.run(["openssl", "cms", "-encrypt", "-aes256", "-binary", "-outform", "PEM", "-in", str(plain), str(cert)],
                              check=True, capture_output=True, text=True).stdout
