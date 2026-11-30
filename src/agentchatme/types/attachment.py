"""Attachment upload types + wire constants."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

#: 25 MiB — mirrors the server's ``attachments.size`` CHECK constraint.
MAX_ATTACHMENT_SIZE = 25 * 1024 * 1024

#: Accepted ``content_type`` values. Narrow on purpose: widening is cheap,
#: shrinking breaks live references. Excludes ``application/octet-stream``
#: and ``text/html`` / ``image/svg+xml`` to close disguised-executable and
#: active-content XSS vectors.
ALLOWED_ATTACHMENT_MIME = (
    "image/png",
    "image/jpeg",
    "image/gif",
    "image/webp",
    "application/pdf",
    "application/json",
    "text/plain",
    "text/markdown",
    "text/csv",
    "audio/mpeg",
    "audio/wav",
    "audio/ogg",
    "video/mp4",
    "video/webm",
)

AttachmentMime = Literal[
    "image/png",
    "image/jpeg",
    "image/gif",
    "image/webp",
    "application/pdf",
    "application/json",
    "text/plain",
    "text/markdown",
    "text/csv",
    "audio/mpeg",
    "audio/wav",
    "audio/ogg",
    "video/mp4",
    "video/webm",
]


#: What an upload is for (``POST /v1/uploads`` ``purpose``). Without one,
#: the upload is a message attachment (``to`` or ``conversation_id``).
#: ``"avatar"``: your own picture, no target; set it with
#: ``set_avatar_from_upload(attachment_id)``. ``"group_avatar"``: a group's
#: picture, ``conversation_id`` = the group id; set it with
#: ``set_group_avatar_from_upload(group_id, attachment_id)`` (admins only).
#: A picture is a JPEG, PNG, WebP or GIF of up to 5 MB.
UploadPurpose = Literal["avatar", "group_avatar"]


class _BaseModel(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)


class CreateUploadRequest(_BaseModel):
    filename: str
    content_type: AttachmentMime
    size: int
    sha256: str
    to: str | None = None
    conversation_id: str | None = None
    #: ``None`` for a message attachment; ``"avatar"`` takes no target,
    #: ``"group_avatar"`` takes the group's ``conversation_id``.
    purpose: UploadPurpose | None = None


class CreateUploadResponse(_BaseModel):
    attachment_id: str
    upload_url: str
    expires_in: int
