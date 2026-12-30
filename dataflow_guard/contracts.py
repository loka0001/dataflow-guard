import json
import re

from pydantic import BaseModel, Field, field_validator, model_validator

VALID_DATA_TYPES = {"int", "float", "str", "datetime", "bool"}
# Table and column names are interpolated into SQL, so only plain identifiers are allowed.
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid identifier {value!r}: use letters, digits and underscores")
    return value


class ColumnContract(BaseModel):
    name: str
    data_type: str
    nullable: bool = False
    min_value: float | None = None
    max_value: float | None = None
    regex_pattern: str | None = None
    allowed_values: list[str] | None = None
    description: str | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str) -> str:
        return _identifier(v)

    @field_validator("data_type")
    @classmethod
    def validate_type(cls, v: str) -> str:
        v_clean = v.strip().lower()
        if v_clean not in VALID_DATA_TYPES:
            raise ValueError(f"Unsupported data_type: {v}. Must be one of {VALID_DATA_TYPES}")
        return v_clean


class DataContract(BaseModel):
    name: str
    version: str = "1.0.0"
    primary_key: list[str] = Field(default_factory=list)
    columns: list[ColumnContract]
    max_quarantine_rate: float = Field(default=0.25, ge=0.0, le=1.0)
    description: str | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, v: str) -> str:
        if v.lower().startswith("dataflow_"):
            raise ValueError("Contract names starting with 'dataflow_' are reserved")
        return _identifier(v)

    @model_validator(mode="after")
    def primary_key_is_declared(self) -> "DataContract":
        declared = [c.name for c in self.columns]
        if len(set(declared)) != len(declared):
            raise ValueError("Column names must be unique")
        unknown = [pk for pk in self.primary_key if pk not in declared]
        if unknown:
            raise ValueError(f"Primary key columns are not declared: {unknown}")
        return self

    @field_validator("primary_key")
    @classmethod
    def validate_pk(cls, v: list[str]) -> list[str]:
        if not v:
            raise ValueError("Primary key cannot be empty")
        return v

    def get_column(self, col_name: str) -> ColumnContract | None:
        for col in self.columns:
            if col.name == col_name:
                return col
        return None

    @classmethod
    def from_json(cls, json_path: str) -> "DataContract":
        with open(json_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return cls(**data)

    def to_json(self, json_path: str):
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(self.model_dump(), f, indent=2)
