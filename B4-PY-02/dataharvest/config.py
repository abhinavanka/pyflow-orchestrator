"""Source configuration: what to crawl and how, loaded from a YAML file."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator


class FieldRule(BaseModel):
    """How to read one value out of an item: a CSS selector plus what to take from it."""

    selector: str
    attr: str = "text"  # "text" = the visible text, otherwise an HTML attribute such as href
    type: Literal["text", "price", "number", "url"] = "text"  # how to validate and clean it
    required: bool = False  # items missing a required field are rejected


class SourceConfig(BaseModel):
    name: str
    start_url: str
    render: Literal["static", "js"] = "static"
    item_selector: str
    fields: dict[str, FieldRule]
    key_field: str  # which field identifies an item between runs (used for change detection)
    next_page_selector: str | None = None
    max_pages: int = Field(default=1, ge=1, le=500)
    delay_seconds: float = Field(default=1.0, ge=0)
    max_retries: int = Field(default=3, ge=0, le=10)
    backoff_seconds: float = Field(default=1.0, gt=0)
    max_backoff_seconds: float = Field(default=60.0, gt=0)
    respect_crawl_delay: bool = True
    use_proxies: bool = False
    proxy_failure_threshold: int = Field(default=3, ge=1)
    proxy_cooldown_seconds: int = Field(default=60, ge=1)


    browser_timeout_ms: int = Field(default=30000, ge=1000, le=120000)
    wait_for_selector: str | None = None
    render_wait_ms: int = Field(default=0, ge=0, le=30000)


    @field_validator("start_url")
    @classmethod
    def must_be_http(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")):
            raise ValueError("start_url must start with http:// or https://")
        return value

    @model_validator(mode="after")
    def key_field_must_exist(self) -> "SourceConfig":
        if self.key_field not in self.fields:
            raise ValueError(f"key_field '{self.key_field}' is not one of the fields")
        return self


def load_source(path: str | Path) -> SourceConfig:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return SourceConfig(**data)
