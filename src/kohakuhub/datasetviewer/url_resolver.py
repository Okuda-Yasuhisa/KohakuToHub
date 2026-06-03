from __future__ import annotations

import os
from urllib.parse import urljoin, urlparse

import httpx


def to_internal_viewer_url(url: str) -> str:
    """Dataset Viewer内部用URLに変換する。"""
    internal_base_url = os.getenv("KOHAKU_HUB_INTERNAL_BASE_URL")
    public_base_url = os.getenv("KOHAKU_HUB_BASE_URL")

    if not internal_base_url:
        return url

    internal_base_url = internal_base_url.rstrip("/")

    if url.startswith("/"):
        return f"{internal_base_url}{url}"

    if public_base_url:
        public_base_url = public_base_url.rstrip("/")

        if url.startswith(public_base_url + "/"):
            return internal_base_url + url[len(public_base_url):]

        parsed_url = urlparse(url)
        parsed_public = urlparse(public_base_url)

        if parsed_url.netloc == parsed_public.netloc:
            path = parsed_url.path
            if parsed_url.query:
                path += "?" + parsed_url.query
            return internal_base_url + path

    return url


def resolve_duckdb_url(url: str) -> str:
    """DuckDBに渡すURLを解決する。

    KohakuHubの /resolve/... はGETで302を返すことがある。
    DuckDBがこの302を正しく扱えないため、事前にLocationを取り出す。
    """
    viewer_url = to_internal_viewer_url(url)

    if "/resolve/" not in viewer_url:
        return viewer_url

    with httpx.Client(follow_redirects=False, timeout=30) as client:
        response = client.get(viewer_url)

    if response.status_code in {301, 302, 303, 307, 308}:
        location = response.headers.get("location")
        if location:
            return urljoin(viewer_url, location)

    return viewer_url
