"""
══════════════════════════════════════════════════════════════════════════════
MOD-03 · Pydantic v2 Mastery
FastAPI Mastery Curriculum — Intermediate Phase
══════════════════════════════════════════════════════════════════════════════

Run: .venv/bin/python3 mod03_pydantic_v2.py
"""

from __future__ import annotations

import json
from datetime import datetime
from enum import Enum
from typing import Annotated, Any, Literal
from uuid import UUID, uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    EmailStr,
    Field,
    TypeAdapter,
    field_validator,
    model_validator,
    field_serializer,
    computed_field,
)
from pydantic import ValidationError


def section(title: str):
    print(f"\n{'─'*60}")
    print(f"  {title}")
    print(f"{'─'*60}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1: BaseModel Internals
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  In Pydantic v2, validation is powered by pydantic-core (Rust).
  Each model has a __pydantic_core_schema__ that is compiled once at class
  creation time — not on every instantiation. This is why v2 is ~5-50x faster
  than v1.

  Key model internals:
    model.__pydantic_fields__   → dict of FieldInfo per field
    model.model_fields          → same, public alias
    model.model_json_schema()   → OpenAPI-compatible JSON schema
    model.__pydantic_validator__ → the compiled Rust validator
"""

class UserBase(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = Field(min_length=2, max_length=100)
    email: str  # we'll add a real EmailStr validator below
    age: int = Field(ge=0, le=150, description="Age in years")
    created_at: datetime = Field(default_factory=datetime.utcnow)

def demo_base_model():
    section("1. BaseModel Internals")

    # Normal instantiation with validation
    user = UserBase(name="Alice", email="alice@example.com", age=30)
    print(f"  id={user.id}, name={user.name}, age={user.age}")

    # model_fields shows the field metadata
    for fname, finfo in UserBase.model_fields.items():
        print(f"  field '{fname}': required={finfo.is_required()}, default={finfo.default}")

    # JSON schema (what FastAPI uses for OpenAPI docs)
    schema = UserBase.model_json_schema()
    print(f"\n  JSON schema keys: {list(schema.keys())}")

    # Validation errors are rich and structured
    try:
        UserBase(name="A", email="bad", age=200)
    except ValidationError as e:
        print(f"\n  ValidationError ({e.error_count()} errors):")
        for err in e.errors():
            print(f"    loc={err['loc']} | type={err['type']} | msg={err['msg']}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2: Field Validators (@field_validator, @model_validator)
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  @field_validator runs on a single field's value.
    mode='before' → runs before Pydantic's own type coercion
    mode='after'  → runs after type coercion (value already correct type)

  @model_validator runs on the whole model.
    mode='before' → receives raw dict, before any field parsing
    mode='after'  → receives the fully constructed model instance
"""

class RegistrationForm(BaseModel):
    username: str
    password: str
    password_confirm: str
    email: str
    age: int

    @field_validator("username", mode="before")
    @classmethod
    def lowercase_username(cls, v: Any) -> str:
        """Strip whitespace and lowercase before type validation."""
        return str(v).strip().lower()

    @field_validator("email", mode="after")
    @classmethod
    def validate_email_domain(cls, v: str) -> str:
        """Custom domain rule — reject disposable emails."""
        banned = ["tempmail.com", "throwaway.com"]
        domain = v.split("@")[-1] if "@" in v else ""
        if domain in banned:
            raise ValueError(f"Email domain '{domain}' not allowed")
        return v.lower()

    @field_validator("age", mode="after")
    @classmethod
    def must_be_adult(cls, v: int) -> int:
        if v < 18:
            raise ValueError("Must be 18+ to register")
        return v

    @model_validator(mode="after")
    def passwords_must_match(self) -> RegistrationForm:
        """Runs after all fields are validated. Has access to full model."""
        if self.password != self.password_confirm:
            raise ValueError("Passwords do not match")
        return self

def demo_validators():
    section("2. Field & Model Validators")

    # Valid
    form = RegistrationForm(
        username="  Alice  ",
        password="secret123",
        password_confirm="secret123",
        email="ALICE@gmail.com",
        age=25,
    )
    print(f"  username='{form.username}' email='{form.email}'")

    # Password mismatch
    try:
        RegistrationForm(
            username="bob", password="abc", password_confirm="xyz",
            email="bob@gmail.com", age=20,
        )
    except ValidationError as e:
        print(f"  Password mismatch → {e.errors()[0]['msg']}")

    # Underage
    try:
        RegistrationForm(
            username="kid", password="abc", password_confirm="abc",
            email="kid@gmail.com", age=15,
        )
    except ValidationError as e:
        print(f"  Underage → {e.errors()[0]['msg']}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3: Custom Types & Annotated Types
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Annotated[T, ...] lets you attach metadata and validators to any type
  without subclassing. This is the Pydantic v2 way to define reusable types.

  TypeAdapter lets you use Pydantic validation on any type — not just models.
  Useful for validating list[MyModel] or dict[str, int] directly.
"""

# Reusable constrained types
PositiveInt    = Annotated[int, Field(gt=0)]
ShortStr       = Annotated[str, Field(min_length=1, max_length=50)]
def NonEmptyList(inner_type: Any) -> Any:
    """Factory for Annotated[list[T], min_length=1] — works as NonEmptyList(str)."""
    return Annotated[list[inner_type], Field(min_length=1)]

class Product(BaseModel):
    name:     ShortStr
    price:    Annotated[float, Field(gt=0, description="Price in USD")]
    quantity: PositiveInt
    tags:     NonEmptyList(str) = Field(default_factory=list)

def demo_custom_types():
    section("3. Custom & Annotated Types")

    p = Product(name="Widget", price=9.99, quantity=100, tags=["sale", "new"])
    print(f"  Product: {p.model_dump()}")

    # TypeAdapter: validate without a BaseModel
    adapter = TypeAdapter(list[int])
    result = adapter.validate_python(["1", "2", "3"])  # coerces strings → ints
    print(f"  TypeAdapter list[int]: {result}")

    # Validate JSON directly
    result = adapter.validate_json("[10, 20, 30]")
    print(f"  TypeAdapter from JSON: {result}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 4: Discriminated Unions & Recursive Models
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Discriminated unions use a shared "type" (or "kind") field to tell Pydantic
  which model branch to validate against. Much faster than plain Union because
  Pydantic jumps directly to the right model instead of trying each one.

  Recursive models work natively in v2 — just use `model_rebuild()` if you
  need forward references.
"""

class Circle(BaseModel):
    kind: Literal["circle"]
    radius: float

class Rectangle(BaseModel):
    kind: Literal["rectangle"]
    width: float
    height: float

class Triangle(BaseModel):
    kind: Literal["triangle"]
    base: float
    height: float

# Discriminated union — Pydantic uses 'kind' field to pick the right model
Shape = Annotated[
    Circle | Rectangle | Triangle,
    Field(discriminator="kind")
]

class Drawing(BaseModel):
    title: str
    shapes: list[Shape]

# Recursive model (tree node)
class TreeNode(BaseModel):
    value: int
    children: list[TreeNode] = Field(default_factory=list)

TreeNode.model_rebuild()  # required for self-referential models

def demo_discriminated_unions():
    section("4. Discriminated Unions & Recursive Models")

    data = {
        "title": "My Drawing",
        "shapes": [
            {"kind": "circle", "radius": 5.0},
            {"kind": "rectangle", "width": 10.0, "height": 4.0},
            {"kind": "triangle", "base": 3.0, "height": 6.0},
        ]
    }
    drawing = Drawing.model_validate(data)
    for shape in drawing.shapes:
        print(f"  Shape: {type(shape).__name__} → {shape.model_dump()}")

    # Recursive tree
    tree = TreeNode(value=1, children=[
        TreeNode(value=2, children=[TreeNode(value=4), TreeNode(value=5)]),
        TreeNode(value=3),
    ])
    print(f"\n  Tree root={tree.value}, children={[c.value for c in tree.children]}")


# let's make a specific use case of this:
# from typing import Literal, Annotated, Union
# from fastapi import FastAPI, Body
# from pydantic import BaseModel, Field

# app = FastAPI()

# # 1. Define the specific blueprints
# class EmailNotification(BaseModel):
#     kind: Literal["email"]
#     email_address: str
#     subject: str

# class SMSNotification(BaseModel):
#     kind: Literal["sms"]
#     phone_number: str
#     body: str

# # 2. Create the "Smart Router" (The Union)
# Notification = Annotated[
#     Union[EmailNotification, SMSNotification], 
#     Field(discriminator="kind")
# ]

# # 3. Use it in a FastAPI path operation
# @app.post("/send")
# async def send_notification(notification: Notification):
#     # Because of the discriminator, if kind == "email", 
#     # FastAPI guarantees 'email_address' exists.
#     if notification.kind == "email":
#         return {"status": f"Sending email to {notification.email_address}"}
    
#     return {"status": f"Sending SMS to {notification.phone_number}"}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 5: model_config — strict, aliases, populate_by_name
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  model_config replaces the inner class Config from Pydantic v1.
  Key options:
    strict=True          → no coercion at all ("1" won't become 1)
    populate_by_name=True → accept both alias and original field name
    from_attributes=True  → build from ORM objects (replaces orm_mode)
    frozen=True          → model is immutable (instances are hashable)
"""

class StrictModel(BaseModel):
    model_config = ConfigDict(strict=True)
    count: int
    name: str

class AliasModel(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    user_id: int = Field(alias="userId")
    first_name: str = Field(alias="firstName")

# Simulating an ORM object
class FakeORMUser:
    id = 99
    name = "ORM Alice"

class ORMModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: int
    name: str

def demo_model_config():
    section("5. model_config")

    # Strict: no coercion
    try:
        StrictModel(count="1", name="test")  # "1" should fail in strict mode
    except ValidationError as e:
        print(f"  strict=True: '{e.errors()[0]['msg']}'")

    StrictModel(count=1, name="test")
    print(f"  strict=True passed with correct types")

    # Aliases
    m = AliasModel.model_validate({"userId": 1, "firstName": "Bob"})
    print(f"  alias model: user_id={m.user_id}, first_name={m.first_name}")

    # populate_by_name lets you use field name too
    m2 = AliasModel.model_validate({"user_id": 2, "first_name": "Carol"})
    print(f"  by field name: user_id={m2.user_id}, first_name={m2.first_name}")

    # from_attributes (ORM mode)
    orm_user = FakeORMUser()
    model = ORMModel.model_validate(orm_user)
    print(f"  from_attributes: id={model.id}, name={model.name}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 6: Serialization — model_dump, model_dump_json, @field_serializer
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  model_dump()       → returns a Python dict
  model_dump_json()  → returns a JSON bytes string (fast, via Rust)

  Key options:
    include/exclude  → filter fields
    mode='json'      → serialize to JSON-compatible types (datetime → str)
    by_alias=True    → use field aliases in output
    exclude_none=True / exclude_unset=True → omit empty/untouched fields

  @field_serializer → custom serialization logic for a specific field
  @computed_field   → add a property to serialization output
"""

class Article(BaseModel):
    title: str
    body: str
    author: str
    published_at: datetime
    tags: list[str] = Field(default_factory=list)
    internal_notes: str | None = None  # should NOT appear in API responses

    @field_serializer("published_at")
    def serialize_dt(self, dt: datetime) -> str:
        """Custom date format instead of default ISO 8601."""
        return dt.strftime("%B %d, %Y")

    @computed_field
    @property
    def word_count(self) -> int:
        """Computed field — included in serialization automatically."""
        return len(self.body.split())

def demo_serialization():
    section("6. Serialization")

    article = Article(
        title="Mastering FastAPI",
        body="FastAPI is a modern web framework. It is fast. It is awesome.",
        author="Alice",
        published_at=datetime(2025, 6, 1, 12, 0),
        tags=["python", "fastapi"],
        internal_notes="Draft — do not publish",
    )

    # Full dump
    print(f"  word_count (computed_field): {article.word_count}")

    # Exclude sensitive field, include computed field
    public = article.model_dump(
        exclude={"internal_notes"},
        mode="json",        # makes datetime JSON-serializable
    )
    print(f"  public dump keys: {list(public.keys())}")
    print(f"  published_at (custom serializer): {public['published_at']}")

    # Fast JSON bytes
    json_bytes = article.model_dump_json(exclude={"internal_notes"})
    print(f"  JSON bytes length: {len(json_bytes)}")

    # exclude_unset: only serialize fields the caller actually passed
    partial = Article.model_construct(title="Partial", body="x", author="y",
                                      published_at=datetime.utcnow())
    # model_construct skips validation (fast, for trusted data)


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 7: FastAPI Integration Patterns
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  FastAPI uses Pydantic models for:
    - Request body validation (automatic)
    - Response serialization with response_model=
    - response_model_exclude_none=True to clean up responses
    - Annotated[..., Query(...)] for query param constraints

  Best pattern: separate schemas per operation
    UserCreate  → what the client sends (includes password)
    UserRead    → what the API returns (excludes password)
    UserUpdate  → partial updates (all fields Optional)
"""

class UserCreate(BaseModel):
    name: str = Field(min_length=2)
    email: str
    password: str = Field(min_length=8)

class UserRead(BaseModel):
    """Public API response — NEVER expose password."""
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    name: str
    email: str
    created_at: datetime

class UserUpdate(BaseModel):
    """All fields optional for PATCH endpoints."""
    name: str | None = None
    email: str | None = None

def demo_fastapi_patterns():
    section("7. FastAPI Integration Patterns")

    # Simulate what FastAPI does with request body
    raw_body = '{"name": "Dave", "email": "dave@test.com", "password": "secure123"}'
    user_in = UserCreate.model_validate_json(raw_body)
    print(f"  UserCreate: name={user_in.name}, email={user_in.email}")
    print(f"  Password present in UserCreate: {'password' in user_in.model_dump()}")

    # Simulate response serialization (password never in UserRead)
    user_out = UserRead(
        id=uuid4(), name=user_in.name,
        email=user_in.email, created_at=datetime.utcnow()
    )
    response_json = user_out.model_dump_json()
    parsed = json.loads(response_json)
    print(f"  UserRead keys: {list(parsed.keys())}")
    print(f"  Password in response: {'password' in parsed}")

    # PATCH update — only set fields are applied
    patch = UserUpdate(name="David")   # only name provided
    print(f"\n  UserUpdate set fields: {patch.model_fields_set}")
    print(f"  Apply only changed fields: {patch.model_dump(exclude_unset=True)}")


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────

def main():
    print("═" * 60)
    print("  MOD-03: Pydantic v2 Mastery")
    print("═" * 60)

    demo_base_model()
    demo_validators()
    demo_custom_types()
    demo_discriminated_unions()
    demo_model_config()
    demo_serialization()
    demo_fastapi_patterns()

    print("\n" + "═" * 60)
    print("  MOD-03 Complete! Key takeaways:")
    print("  • v2 validation is compiled Rust — ~5-50x faster than v1")
    print("  • @field_validator mode='before' → raw | mode='after' → typed")
    print("  • @model_validator mode='after' → access full model for cross-field rules")
    print("  • Annotated[T, Field(...)] = reusable constrained types")
    print("  • Discriminated unions are faster than plain Union")
    print("  • Separate UserCreate / UserRead / UserUpdate — never one model for all")
    print("  • model_dump(exclude_unset=True) is essential for PATCH endpoints")
    print("═" * 60)


if __name__ == "__main__":
    main()
