"""Local development only. Private signing key stays outside source control."""
import argparse
import json
import os
import time
import jwt
from cryptography.hazmat.primitives.serialization import load_pem_private_key

parser=argparse.ArgumentParser()
parser.add_argument("--key",default="dev-private.pem")
parser.add_argument("--device",default="demo-device")
parser.add_argument("--tenant",default="demo")
parser.add_argument("--location",default="location")
parser.add_argument("--jwks",action="store_true")
args=parser.parse_args()
key=load_pem_private_key(open(args.key,"rb").read(),password=None)
if args.jwks:
    public=json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
    print(json.dumps({"keys":[{**public,"kid":"poc-dev","alg":"RS256","use":"sig"}]}))
else:
    now=int(time.time())
    print(jwt.encode({"iss":os.environ["JWT_ISSUER"],"aud":os.environ["JWT_AUDIENCE"],
                      "sub":args.device,"tenant_id":args.tenant,"location_id":args.location,
                      "iat":now,"exp":now+900},key,algorithm="RS256",headers={"kid":"poc-dev"}))
