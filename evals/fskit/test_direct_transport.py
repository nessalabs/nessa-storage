import base64
import unittest

from direct_transport import ReadGrant, refusal, reconcile_attempts


class Partial:
    def __init__(self):
        self.status = 206
        self.headers = [("ETag",'"'+"a"*32+'"'), ("Content-Length","5"), ("Content-Range","bytes 2-6/7")]

    def getheaders(self):
        return self.headers


class RegionalReadTests(unittest.TestCase):
    def setUp(self):
        self.bucket = "nessa-media-eval-"+"b"*24
        self.url = ("https://"+self.bucket+".s3.ca-west-1.amazonaws.com/fixture/proxy-small.mp4"
                    "?X-Amz-SignedHeaders=host&X-Amz-Signature=test")
        self.movie = dict(name="proxy-small.mp4",size=7,sha="01"*32)
        self.receipt = dict(ETag='"'+"a"*32+'"', ServerSideEncryption="AES256",
                            ChecksumSHA256=base64.b64encode(bytes([1])*32).decode())
        self.grant = self.issue()

    def issue(self):
        return ReadGrant.verified(self.bucket,self.url,self.receipt,self.movie)

    def test_exact_range(self):
        self.assertEqual(self.grant.require_partial(Partial(),2,6),"bytes 2-6/7")
        self.assertNotIn("Signature",repr(self.grant))

    def test_origin(self):
        original = self.url
        for old,new in [("https:","http:"),("https://","https://evil@"),
                        ("amazonaws.com","amazonaws.com.evil"),("ca-west-1","us-east-1"),
                        ("proxy-small","stream"),(self.bucket,"other"),("Signature","Other")]:
            with self.subTest(old=old):
                self.url = original.replace(old,new)
                with self.assertRaises(ValueError):
                    self.issue()

    def test_ambiguous_signing_query(self):
        endpoint, query = self.url.split("?")
        for parameter in ("X-Amz-SignedHeaders", "X-Amz-Signature"):
            for blank in (parameter, parameter + "="):
                for malformed in (f"{blank}&{query}", f"{query}&{blank}"):
                    with self.subTest(query=malformed):
                        self.url = f"{endpoint}?{malformed}"
                        with self.assertRaisesRegex(ValueError, "unexpected regional grant"):
                            self.issue()
        self.url = f"{endpoint}?X-Amz-SignedHeaders=host&X-Amz-Signature="
        with self.assertRaisesRegex(ValueError, "unexpected regional grant"):
            self.issue()

    def test_receipt(self):
        for k,v in [("ChecksumSHA256","YQ=="),("ServerSideEncryption",""),("ETag",'W/"1"')]:
            original = self.receipt[k]
            self.receipt[k] = v
            with self.assertRaises(ValueError):
                self.issue()
            self.receipt[k] = original

    def test_status(self):
        for code in (200,302,403,412,416,503):
            response = Partial()
            response.status = code
            with self.assertRaises(ValueError):
                self.grant.require_partial(response,2,6)

    def test_ambiguous(self):
        for extra in [("content-length","5"),("ETAG",self.grant.etag),
                      ("Content-Encoding","gzip"),("Transfer-Encoding","chunked"),
                      ("content-range","bytes 2-6/7")]:
            response = Partial()
            response.headers.append(extra)
            with self.assertRaises(ValueError):
                self.grant.require_partial(response,2,6)

    def test_wrong_range(self):
        for i,v in enumerate(['"'+"b"*32+'"',"6","bytes 2-6/8"]):
            response = Partial()
            response.headers[i] = (response.headers[i][0],v)
            with self.assertRaises(ValueError):
                self.grant.require_partial(response,2,6)
        for lo,hi in ((-1,3),(2,7),(6,2),(1,5)):
            with self.assertRaises(ValueError):
                self.grant.require_partial(Partial(),lo,hi)

    def test_permanent_errors_do_not_retry(self):
        for status in (200,206,301,403,404,412,416):
            self.assertEqual(refusal(status),412)
        for status in (None,429,500,502,503,504):
            self.assertEqual(refusal(status),503)

    def test_inflight_requests_cannot_disappear(self):
        reconcile_attempts(["a","b"],["b","a"])
        for completed in (["a"],["a","a"],["a","b","c"]):
            with self.assertRaises(ValueError):
                reconcile_attempts(["a","b"],completed)
        with self.assertRaises(ValueError):
            reconcile_attempts(["a","a"],["a","a"])
