"""Pin a private lab request to one regional S3 object, without following redirects."""
import base64
from dataclasses import dataclass, field
import re
from urllib.parse import urlsplit, parse_qs


@dataclass(frozen=True)
class ReadGrant:
    host: str = field(repr=False)
    target: str = field(repr=False)
    etag: str
    size: int

    @classmethod
    def verified(cls, bucket, url, receipt, movie):
        u = urlsplit(url)
        host = f"{bucket}.s3.ca-west-1.amazonaws.com"
        query = parse_qs(u.query, keep_blank_values=True)
        signatures = query.get("X-Amz-Signature", [])
        if (not re.fullmatch(r"nessa-media-eval-[a-f0-9]{24}",bucket)
                or u.scheme != "https" or u.netloc != host or u.fragment
                or u.path != "/fixture/"+movie["name"]
                or query.get("X-Amz-SignedHeaders") != ["host"]
                or len(signatures) != 1 or not signatures[0]):
            raise ValueError("unexpected regional grant")
        if (not re.fullmatch(r'"[a-f0-9]{32}"', receipt["ETag"])
                or receipt["ServerSideEncryption"] != "AES256"
                or base64.b64decode(receipt["ChecksumSHA256"], validate=True).hex() != movie["sha"]):
            raise ValueError("upload receipt differs from manifest")
        return cls(host, u.path + "?" + u.query, receipt["ETag"], movie["size"])

    def require_partial(self, response, start, end):
        headers = response.getheaders()

        def values(key):
            return [v for k,v in headers if k.lower()==key]

        expected = f"bytes {start}-{end}/{self.size}"
        if (not 0 <= start <= end < self.size or response.status != 206
                or values("content-range") != [expected]
                or values("content-length") != [str(end-start+1)]
                or values("etag") != [self.etag] or values("transfer-encoding")
                or values("content-encoding") not in ([],["identity"])):
            raise ValueError("regional range rejected")
        return expected


def refusal(status):
    return 503 if status in (None, 429, 500, 502, 503, 504) else 412


def reconcile_attempts(started, completed):
    if len(started) != len(set(started)) or sorted(started) != sorted(completed):
        raise ValueError("missing, duplicated or unfinished regional GET")
