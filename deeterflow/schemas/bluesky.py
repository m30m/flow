from deeterflow.schemas.base import BaseRecord


class BlueskyPost(BaseRecord):
    did: str
    rkey: str
    cid: str
    text: str
    langs: list[str] = []
