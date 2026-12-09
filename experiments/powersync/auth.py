import os
import re
import jwt
from fastapi import HTTPException, Header
from domain import Device

def authenticate(authorization: str = Header(...)):
    if not authorization.startswith("Bearer "):
        raise HTTPException(401,"bearer token required")
    try:
        claims=jwt.decode(authorization[7:],os.environ["JWT_PUBLIC_KEY"].replace("\\n","\n"),
                          algorithms=["RS256"],audience=os.environ["JWT_AUDIENCE"],
                          issuer=os.environ["JWT_ISSUER"],
                          options={"require":["exp","iat","iss","aud","sub","tenant_id","location_id"]})
        values=[claims["tenant_id"],claims["location_id"],claims["sub"]]
        if not all(isinstance(v,str) and re.fullmatch(r"[A-Za-z0-9_-]{1,64}",v) for v in values):
            raise ValueError("invalid scope")
        return Device(*values)
    except (jwt.PyJWTError,ValueError) as exc:
        raise HTTPException(401,"invalid device token") from exc
