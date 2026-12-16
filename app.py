"""
ResumeIQ - AI-Driven Resume Screening & Candidate Evaluation Platform on AWS
============================================================================
Backend built with Python Flask, Boto3 (DynamoDB, SNS, STS/IAM), JWT, and bcrypt.
All backend application logic resides in this single app.py module.
"""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
import io
import json
import os
import re
import time
import uuid

import bcrypt
import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request
import jwt

# Optional document parsers (listed in requirements.txt)
try:
    from pypdf import PdfReader
except ImportError:
    PdfReader = None

try:
    import docx
except ImportError:
    docx = None

# ------------------------------------------------------------------------------
# 1. Configuration & Flask App Initialization
# ------------------------------------------------------------------------------
load_dotenv()

app = Flask(__name__, template_folder="templates")
app.config["MAX_CONTENT_LENGTH"] = 10 * 1024 * 1024  # 10 MB max upload size

JWT_SECRET_KEY = os.getenv("JWT_SECRET_KEY", "dev-change-this-secret-key-in-production")
JWT_EXPIRY_HOURS = int(os.getenv("JWT_EXPIRY_HOURS", "24"))
STORAGE_MODE = os.getenv("STORAGE_MODE", "aws").strip().lower()

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
DYNAMODB_USERS_TABLE = os.getenv("DYNAMODB_USERS_TABLE", "ResumeIQ_Users")
DYNAMODB_CANDIDATES_TABLE = os.getenv("DYNAMODB_CANDIDATES_TABLE", "ResumeIQ_Candidates")
DYNAMODB_HISTORY_TABLE = os.getenv("DYNAMODB_HISTORY_TABLE", "ResumeIQ_UploadHistory")
DYNAMODB_CHAT_TABLE = os.getenv("DYNAMODB_CHAT_TABLE", "ResumeIQ_ChatHistory")

SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
SNS_SHORTLIST_THRESHOLD = int(os.getenv("SNS_SHORTLIST_THRESHOLD", "75"))

LOCAL_DB_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "local_data.json")

# ------------------------------------------------------------------------------
# 2. AWS Boto3 Clients & DynamoDB Table Connections
# ------------------------------------------------------------------------------
dynamodb = None
sns_client = None
sts_client = None

users_table = None
candidates_table = None
history_table = None
chat_table = None

if STORAGE_MODE == "aws":
    boto_kwargs = {"region_name": AWS_REGION}
    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if aws_access_key and aws_secret_key:
        boto_kwargs["aws_access_key_id"] = aws_access_key
        boto_kwargs["aws_secret_access_key"] = aws_secret_key

    dynamodb = boto3.resource("dynamodb", **boto_kwargs)
    sns_client = boto3.client("sns", **boto_kwargs)
    sts_client = boto3.client("sts", **boto_kwargs)

    # Connect to the 4 DynamoDB tables
    users_table = dynamodb.Table(DYNAMODB_USERS_TABLE)
    candidates_table = dynamodb.Table(DYNAMODB_CANDIDATES_TABLE)
    history_table = dynamodb.Table(DYNAMODB_HISTORY_TABLE)
    chat_table = dynamodb.Table(DYNAMODB_CHAT_TABLE)


# ------------------------------------------------------------------------------
# 3. Serialization & Database Abstraction Layer (DynamoDB + Local Mode)
# ------------------------------------------------------------------------------
def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_dynamo(value):
    """Recursively convert floats to Decimal for Amazon DynamoDB compatibility."""
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, dict):
        return {k: to_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_dynamo(item) for item in value]
    return value


def from_dynamo(value):
    """Recursively convert DynamoDB Decimal values back to int or float for JSON."""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_dynamo(item) for item in value]
    return value


def _read_local_db() -> dict:
    """Load local JSON fallback store when STORAGE_MODE=local."""
    if not os.path.exists(LOCAL_DB_FILE):
        return {"users": {}, "candidates": {}, "history": {}, "chat": {}}
    with open(LOCAL_DB_FILE, "r", encoding="utf-8") as fh:
        return json.load(fh)


def _write_local_db(data: dict) -> None:
    """Persist local JSON fallback store when STORAGE_MODE=local."""
    with open(LOCAL_DB_FILE, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2)


def db_get_user(email: str):
    """Fetch a recruiter user by email (Partition Key)."""
    email = email.strip().lower()
    if STORAGE_MODE == "local":
        return _read_local_db()["users"].get(email)
    resp = users_table.get_item(Key={"email": email})
    item = resp.get("Item")
    return from_dynamo(item) if item else None


def db_put_user(user_item: dict) -> None:
    """Create or update a recruiter user in ResumeIQ_Users."""
    if STORAGE_MODE == "local":
        data = _read_local_db()
        data["users"][user_item["email"]] = user_item
        _write_local_db(data)
        return
    users_table.put_item(Item=to_dynamo(user_item))


def db_put_candidate(candidate_item: dict) -> None:
    """Store parsed candidate evaluation in ResumeIQ_Candidates."""
    if STORAGE_MODE == "local":
        data = _read_local_db()
        recruiter = candidate_item["recruiter_email"]
        data["candidates"].setdefault(recruiter, {})[candidate_item["candidate_id"]] = candidate_item
        _write_local_db(data)
        return
    candidates_table.put_item(Item=to_dynamo(candidate_item))


def db_list_candidates(recruiter_email: str) -> list:
    """Query all candidate evaluations belonging to a recruiter."""
    if STORAGE_MODE == "local":
        items = list(_read_local_db()["candidates"].get(recruiter_email, {}).values())
        return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)
    resp = candidates_table.query(
        KeyConditionExpression=Key("recruiter_email").eq(recruiter_email)
    )
    items = [from_dynamo(item) for item in resp.get("Items", [])]
    return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)


def db_get_candidate(recruiter_email: str, candidate_id: str):
    """Fetch a single candidate evaluation by Partition Key + Sort Key."""
    if STORAGE_MODE == "local":
        return _read_local_db()["candidates"].get(recruiter_email, {}).get(candidate_id)
    resp = candidates_table.get_item(
        Key={"recruiter_email": recruiter_email, "candidate_id": candidate_id}
    )
    item = resp.get("Item")
    return from_dynamo(item) if item else None


def db_update_candidate_status(recruiter_email: str, candidate_id: str, new_status: str, notes: str = None):
    """Update a candidate's hiring status and optional recruiter notes."""
    if STORAGE_MODE == "local":
        data = _read_local_db()
        item = data["candidates"].get(recruiter_email, {}).get(candidate_id)
        if not item:
            return None
        item["status"] = new_status
        if notes is not None:
            item["recruiter_notes"] = notes
        item["updated_at"] = utc_now_iso()
        _write_local_db(data)
        return item

    update_expr = "SET #st = :st, updated_at = :ua"
    expr_names = {"#st": "status"}
    expr_vals = {":st": new_status, ":ua": utc_now_iso()}
    if notes is not None:
        update_expr += ", recruiter_notes = :rn"
        expr_vals[":rn"] = notes

    resp = candidates_table.update_item(
        Key={"recruiter_email": recruiter_email, "candidate_id": candidate_id},
        UpdateExpression=update_expr,
        ExpressionAttributeNames=expr_names,
        ExpressionAttributeValues=expr_vals,
        ReturnValues="ALL_NEW",
    )
    return from_dynamo(resp.get("Attributes"))


def db_delete_candidate(recruiter_email: str, candidate_id: str) -> None:
    """Delete a candidate evaluation from ResumeIQ_Candidates."""
    if STORAGE_MODE == "local":
        data = _read_local_db()
        data["candidates"].get(recruiter_email, {}).pop(candidate_id, None)
        _write_local_db(data)
        return
    candidates_table.delete_item(
        Key={"recruiter_email": recruiter_email, "candidate_id": candidate_id}
    )


def db_put_history(history_item: dict) -> None:
    """Record a resume upload event in ResumeIQ_UploadHistory."""
    if STORAGE_MODE == "local":
        data = _read_local_db()
        recruiter = history_item["recruiter_email"]
        data["history"].setdefault(recruiter, []).append(history_item)
        _write_local_db(data)
        return
    history_table.put_item(Item=to_dynamo(history_item))


def db_list_history(recruiter_email: str) -> list:
    """Query upload history for a recruiter, newest first."""
    if STORAGE_MODE == "local":
        items = list(_read_local_db()["history"].get(recruiter_email, []))
        return sorted(items, key=lambda x: x.get("upload_id", ""), reverse=True)
    resp = history_table.query(
        KeyConditionExpression=Key("recruiter_email").eq(recruiter_email),
        ScanIndexForward=False,
    )
    return [from_dynamo(item) for item in resp.get("Items", [])]


def db_put_chat(chat_item: dict) -> None:
    """Store a chatbot message in ResumeIQ_ChatHistory."""
    if STORAGE_MODE == "local":
        data = _read_local_db()
        recruiter = chat_item["recruiter_email"]
        data["chat"].setdefault(recruiter, []).append(chat_item)
        _write_local_db(data)
        return
    chat_table.put_item(Item=to_dynamo(chat_item))


def db_list_chat(recruiter_email: str, limit: int = 40) -> list:
    """Fetch recent chatbot messages for a recruiter in chronological order."""
    if STORAGE_MODE == "local":
        items = list(_read_local_db()["chat"].get(recruiter_email, []))
        items.sort(key=lambda x: x.get("message_id", ""))
        return items[-limit:]
    resp = chat_table.query(
        KeyConditionExpression=Key("recruiter_email").eq(recruiter_email),
        ScanIndexForward=False,
        Limit=limit,
    )
    items = [from_dynamo(item) for item in resp.get("Items", [])]
    items.reverse()
    return items


def db_clear_chat(recruiter_email: str) -> None:
    """Clear chatbot history for a recruiter."""
    if STORAGE_MODE == "local":
        data = _read_local_db()
        data["chat"][recruiter_email] = []
        _write_local_db(data)
        return
    resp = chat_table.query(
        KeyConditionExpression=Key("recruiter_email").eq(recruiter_email)
    )
    with chat_table.batch_writer() as batch:
        for item in resp.get("Items", []):
            batch.delete_item(
                Key={"recruiter_email": item["recruiter_email"], "message_id": item["message_id"]}
            )


# ------------------------------------------------------------------------------
# 4. JWT & bcrypt Security Helpers
# ------------------------------------------------------------------------------
def hash_password(plain_password: str) -> str:
    """Hash a plaintext password using bcrypt with an auto-generated salt."""
    hashed = bcrypt.hashpw(plain_password.encode("utf-8"), bcrypt.gensalt())
    return hashed.decode("utf-8")


def verify_password(plain_password: str, password_hash: str) -> bool:
    """Verify a plaintext password against a stored bcrypt hash."""
    try:
        return bcrypt.checkpw(plain_password.encode("utf-8"), password_hash.encode("utf-8"))
    except Exception:
        return False


def generate_jwt(user: dict) -> str:
    """Generate a signed HS256 JWT token for an authenticated recruiter."""
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user["email"],
        "user_id": user["user_id"],
        "full_name": user["full_name"],
        "company": user.get("company", ""),
        "role": user.get("role", "recruiter"),
        "iat": now,
        "exp": now + timedelta(hours=JWT_EXPIRY_HOURS),
    }
    return jwt.encode(payload, JWT_SECRET_KEY, algorithm="HS256")


def token_required(f):
    """Protect API endpoints by requiring a valid Bearer JWT token."""
    @wraps(f)
    def decorated(*args, **kwargs):
        auth_header = request.headers.get("Authorization", "")
        if not auth_header.startswith("Bearer "):
            return jsonify({"error": "Authentication required. Missing Bearer token."}), 401
        token = auth_header.split(" ", 1)[1].strip()
        try:
            decoded = jwt.decode(token, JWT_SECRET_KEY, algorithms=["HS256"])
        except jwt.ExpiredSignatureError:
            return jsonify({"error": "Session expired. Please log in again."}), 401
        except jwt.InvalidTokenError:
            return jsonify({"error": "Invalid authentication token."}), 401
        request.current_user = decoded
        return f(*args, **kwargs)

    return decorated


# ------------------------------------------------------------------------------
# 5. Amazon SNS Notification Helpers
# ------------------------------------------------------------------------------
def send_sns_alert(subject: str, message: str) -> dict:
    """Publish a recruiter alert notification to Amazon SNS."""
    if STORAGE_MODE != "aws":
        return {"sent": False, "mode": "local", "reason": "SNS skipped in local mode."}
    if not SNS_TOPIC_ARN:
        return {"sent": False, "mode": "aws", "reason": "SNS_TOPIC_ARN is not configured."}
    try:
        resp = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],  # Amazon SNS enforces a 100-char Subject limit
            Message=message,
        )
        return {"sent": True, "message_id": resp.get("MessageId")}
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        return {"sent": False, "reason": str(exc)}


def subscribe_email_to_sns(email: str) -> dict:
    """Subscribe a recruiter's email address to the configured Amazon SNS topic."""
    if STORAGE_MODE != "aws":
        return {"subscribed": False, "reason": "Running in local mode without AWS SNS."}
    if not SNS_TOPIC_ARN:
        return {"subscribed": False, "reason": "SNS_TOPIC_ARN is not configured."}
    try:
        resp = sns_client.subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=email,
        )
        return {
            "subscribed": True,
            "subscription_arn": resp.get("SubscriptionArn", "pending confirmation"),
        }
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        return {"subscribed": False, "reason": str(exc)}


# ------------------------------------------------------------------------------
# 6. Resume Parsing & AI Candidate Evaluation Engine
# ------------------------------------------------------------------------------
SKILL_SYNONYMS = {
    "aws": "AWS",
    "amazon web services": "AWS",
    "ec2": "Amazon EC2",
    "s3": "Amazon S3",
    "dynamodb": "Amazon DynamoDB",
    "sns": "Amazon SNS",
    "sqs": "Amazon SQS",
    "lambda": "AWS Lambda",
    "iam": "AWS IAM",
    "cloudformation": "CloudFormation",
    "terraform": "Terraform",
    "docker": "Docker",
    "kubernetes": "Kubernetes",
    "k8s": "Kubernetes",
    "ci/cd": "CI/CD",
    "jenkins": "Jenkins",
    "github actions": "GitHub Actions",
    "linux": "Linux",
    "python": "Python",
    "flask": "Flask",
    "django": "Django",
    "fastapi": "FastAPI",
    "java": "Java",
    "spring boot": "Spring Boot",
    "javascript": "JavaScript",
    "js": "JavaScript",
    "typescript": "TypeScript",
    "ts": "TypeScript",
    "react": "React",
    "reactjs": "React",
    "next.js": "Next.js",
    "nextjs": "Next.js",
    "node.js": "Node.js",
    "nodejs": "Node.js",
    "html": "HTML5",
    "html5": "HTML5",
    "css": "CSS3",
    "css3": "CSS3",
    "tailwind": "Tailwind CSS",
    "sql": "SQL",
    "postgresql": "PostgreSQL",
    "postgres": "PostgreSQL",
    "mysql": "MySQL",
    "mongodb": "MongoDB",
    "redis": "Redis",
    "rest api": "REST APIs",
    "restful": "REST APIs",
    "graphql": "GraphQL",
    "git": "Git",
    "machine learning": "Machine Learning",
    "deep learning": "Deep Learning",
    "nlp": "NLP",
    "natural language processing": "NLP",
    "pytorch": "PyTorch",
    "tensorflow": "TensorFlow",
    "scikit-learn": "Scikit-learn",
    "pandas": "Pandas",
    "numpy": "NumPy",
    "llm": "LLMs",
    "generative ai": "Generative AI",
    "langchain": "LangChain",
    "boto3": "Boto3",
    "jwt": "JWT",
    "oauth": "OAuth 2.0",
    "microservices": "Microservices",
    "agile": "Agile/Scrum",
    "scrum": "Agile/Scrum",
    "communication": "Communication",
    "leadership": "Leadership",
    "problem solving": "Problem Solving",
}

ROLE_PROFILES = {
    "Cloud / AWS Engineer": {
        "required": ["AWS", "Amazon EC2", "Amazon DynamoDB", "AWS IAM", "Python", "Linux", "Docker"],
        "preferred": ["Amazon SNS", "AWS Lambda", "Boto3", "Terraform", "CI/CD", "Kubernetes", "Amazon S3"],
        "min_years": 2,
    },
    "Python Backend Developer": {
        "required": ["Python", "Flask", "REST APIs", "SQL", "Git", "JWT"],
        "preferred": ["Django", "FastAPI", "PostgreSQL", "Amazon DynamoDB", "Docker", "Redis", "AWS", "Boto3"],
        "min_years": 2,
    },
    "Full-Stack Developer": {
        "required": ["JavaScript", "React", "HTML5", "CSS3", "Node.js", "REST APIs", "SQL"],
        "preferred": ["TypeScript", "Python", "Next.js", "MongoDB", "PostgreSQL", "Docker", "AWS", "Git"],
        "min_years": 2,
    },
    "Data Scientist / AI Engineer": {
        "required": ["Python", "Machine Learning", "Pandas", "NumPy", "Scikit-learn", "SQL"],
        "preferred": ["Deep Learning", "PyTorch", "TensorFlow", "NLP", "LLMs", "Generative AI", "AWS"],
        "min_years": 2,
    },
    "DevOps / SRE Engineer": {
        "required": ["AWS", "Docker", "Kubernetes", "CI/CD", "Linux", "Terraform"],
        "preferred": ["GitHub Actions", "Jenkins", "Python", "Amazon EC2", "AWS IAM", "CloudFormation", "Git"],
        "min_years": 3,
    },
}


def extract_text_from_upload(file_storage) -> tuple[str, str]:
    """Extract plain text from uploaded PDF, DOCX, or TXT/MD resume files."""
    filename = file_storage.filename or "resume.txt"
    ext = os.path.splitext(filename)[1].lower()
    raw_bytes = file_storage.read()

    if ext == ".pdf":
        if PdfReader is None:
            raise ValueError("pypdf is not installed on the server to parse PDF files.")
        reader = PdfReader(io.BytesIO(raw_bytes))
        pages = [page.extract_text() or "" for page in reader.pages]
        return "\n".join(pages).strip(), "PDF"

    if ext == ".docx":
        if docx is None:
            raise ValueError("python-docx is not installed on the server to parse DOCX files.")
        document = docx.Document(io.BytesIO(raw_bytes))
        paragraphs = [p.text for p in document.paragraphs if p.text.strip()]
        return "\n".join(paragraphs).strip(), "DOCX"

    if ext in (".txt", ".md", ".csv", ""):
        return raw_bytes.decode("utf-8", errors="ignore").strip(), ext.lstrip(".").upper() or "TXT"

    raise ValueError(f"Unsupported file type '{ext}'. Please upload PDF, DOCX, or TXT.")


def extract_skills_from_text(text: str) -> list:
    """Detect and normalize technical & soft skills present in resume or JD text."""
    lowered = text.lower()
    found = set()
    for alias, canonical in SKILL_SYNONYMS.items():
        pattern = r"(?<![a-z0-9])" + re.escape(alias) + r"(?![a-z0-9])"
        if re.search(pattern, lowered):
            found.add(canonical)
    return sorted(found)


def extract_candidate_profile(text: str, filename: str) -> dict:
    """Extract candidate contact details, education, and experience from resume text."""
    lines = [line.strip() for line in text.splitlines() if line.strip()]

    # Name heuristic: first non-contact line near the top of the resume
    candidate_name = os.path.splitext(filename)[0].replace("_", " ").replace("-", " ").title()
    for line in lines[:6]:
        if (
            2 <= len(line.split()) <= 4
            and "@" not in line
            and not re.search(r"\d{4,}", line)
            and not any(k in line.lower() for k in ("resume", "curriculum", "summary", "profile", "http"))
        ):
            candidate_name = re.sub(r"[^A-Za-z .'-]", "", line).strip() or candidate_name
            break

    email_match = re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", text)
    phone_match = re.search(r"(\+?\d[\d\s\-().]{8,16}\d)", text)

    # Experience years: explicit mention ("5+ years") or year range calculation
    exp_years = 0.0
    explicit_exp = re.findall(r"(\d+(?:\.\d+)?)\s*\+?\s*(?:years?|yrs?)\s+(?:of\s+)?(?:experience|exp)?", text.lower())
    if explicit_exp:
        exp_years = max(float(val) for val in explicit_exp if float(val) <= 40)
    else:
        years = [int(y) for y in re.findall(r"\b(20\d{2}|199\d)\b", text)]
        if len(years) >= 2:
            span = max(years) - min(years)
            if 0 < span <= 35:
                exp_years = float(span)

    # Education detection
    edu_keywords = [
        ("Ph.D", r"\bph\.?d\b|\bdoctorate\b"),
        ("Master's Degree", r"\bm\.?s\.?\b|\bm\.?tech\b|\bmba\b|\bmaster'?s?\b"),
        ("Bachelor's Degree", r"\bb\.?s\.?\b|\bb\.?tech\b|\bb\.?e\.?\b|\bbachelor'?s?\b"),
    ]
    education = "Not Specified"
    for label, pattern in edu_keywords:
        if re.search(pattern, text.lower()):
            education = label
            break

    # Certifications
    cert_matches = re.findall(
        r"(aws certified[^,\n.]*|certified kubernetes[^,\n.]*|azure [^,\n.]*certified|google cloud [^,\n.]*)",
        text,
        flags=re.IGNORECASE,
    )
    certifications = sorted({c.strip().title() for c in cert_matches})[:5]

    return {
        "candidate_name": candidate_name,
        "candidate_email": email_match.group(0) if email_match else "Not Provided",
        "phone": phone_match.group(1).strip() if phone_match else "Not Provided",
        "experience_years": round(exp_years, 1),
        "education": education,
        "certifications": certifications,
    }


def evaluate_resume(text: str, filename: str, target_role: str, custom_jd: str = "") -> dict:
    """Score and analyze a candidate resume against a target role or custom JD."""
    profile = extract_candidate_profile(text, filename)
    extracted_skills = extract_skills_from_text(text)
    skill_set = set(extracted_skills)

    if target_role == "Custom Job Description" and custom_jd.strip():
        jd_skills = extract_skills_from_text(custom_jd)
        required_skills = jd_skills[:8] if jd_skills else ["Python", "AWS", "REST APIs"]
        preferred_skills = jd_skills[8:]
        min_years = 2
    else:
        role_cfg = ROLE_PROFILES.get(target_role, ROLE_PROFILES["Cloud / AWS Engineer"])
        required_skills = role_cfg["required"]
        preferred_skills = role_cfg["preferred"]
        min_years = role_cfg["min_years"]

    matched_required = [s for s in required_skills if s in skill_set]
    matched_preferred = [s for s in preferred_skills if s in skill_set]
    missing_required = [s for s in required_skills if s not in skill_set]
    missing_preferred = [s for s in preferred_skills if s not in skill_set]

    # Weighted Scoring Breakdown (100 points total)
    req_score = (len(matched_required) / max(len(required_skills), 1)) * 55.0
    pref_score = (len(matched_preferred) / max(len(preferred_skills), 1)) * 20.0 if preferred_skills else 15.0
    exp_ratio = min(profile["experience_years"] / max(min_years, 1), 1.25)
    exp_score = min(exp_ratio * 12.0, 15.0)
    completeness_score = 0.0
    if profile["candidate_email"] != "Not Provided":
        completeness_score += 3.0
    if profile["education"] != "Not Specified":
        completeness_score += 4.0
    if profile["certifications"] or re.search(r"\b\d+%", text):
        completeness_score += 3.0

    total_score = round(min(req_score + pref_score + exp_score + completeness_score, 100.0), 1)

    if total_score >= SNS_SHORTLIST_THRESHOLD:
        status = "Shortlisted"
    elif total_score >= 50:
        status = "Needs Review"
    else:
        status = "Not Fit"

    strengths = []
    if matched_required:
        strengths.append(f"Strong core coverage ({len(matched_required)}/{len(required_skills)} required skills): {', '.join(matched_required[:5])}.")
    if matched_preferred:
        strengths.append(f"Valuable bonus skills detected: {', '.join(matched_preferred[:4])}.")
    if profile["experience_years"] >= min_years:
        strengths.append(f"Meets experience target with {profile['experience_years']} years of relevant background.")
    if profile["certifications"]:
        strengths.append(f"Verified certifications: {', '.join(profile['certifications'])}.")
    if not strengths:
        strengths.append("Resume parsed cleanly; candidate demonstrates foundational technical literacy.")

    gaps = []
    if missing_required:
        gaps.append(f"Missing required skills for {target_role}: {', '.join(missing_required[:5])}.")
    if profile["experience_years"] < min_years:
        gaps.append(f"Estimated experience ({profile['experience_years']} yrs) is below target ({min_years}+ yrs).")
    if not gaps:
        gaps.append("No major skill gaps detected for this role benchmark.")

    ai_summary = (
        f"{profile['candidate_name']} scored {total_score}% for {target_role} ({status}). "
        f"Matched {len(matched_required)} of {len(required_skills)} required skills and "
        f"{len(matched_preferred)} preferred skills with {profile['experience_years']} yrs experience."
    )

    return {
        **profile,
        "target_role": target_role,
        "match_score": total_score,
        "status": status,
        "extracted_skills": extracted_skills,
        "matched_skills": matched_required + matched_preferred,
        "missing_skills": missing_required + missing_preferred[:3],
        "strengths": strengths,
        "gaps": gaps,
        "ai_summary": ai_summary,
        "score_breakdown": {
            "required_skills": round(req_score, 1),
            "preferred_skills": round(pref_score, 1),
            "experience": round(exp_score, 1),
            "profile_quality": round(completeness_score, 1),
        },
        "raw_text_preview": text[:600],
    }


# ------------------------------------------------------------------------------
# 7. Intelligent Recruiter Chatbot Assistant
# ------------------------------------------------------------------------------
def generate_chatbot_reply(query: str, candidates: list, history: list) -> tuple[str, list]:
    """Answer recruiter questions using live DynamoDB candidate & history data."""
    q = query.strip().lower()
    referenced = []

    if not candidates:
        return (
            "Your candidate pipeline is currently empty. Upload a PDF, DOCX, or TXT resume on the dashboard "
            "(or paste sample resume text), and I will analyze skills, rank top fits, and answer questions about your applicants.",
            [],
        )

    total = len(candidates)
    shortlisted = [c for c in candidates if c.get("status") == "Shortlisted"]
    avg_score = round(sum(float(c.get("match_score", 0)) for c in candidates) / total, 1)

    # 1. Pipeline stats / overview
    if any(k in q for k in ("stat", "overview", "how many", "summary", "pipeline", "count")) and "candidate" not in q:
        top = max(candidates, key=lambda c: float(c.get("match_score", 0)))
        referenced.append(top["candidate_name"])
        return (
            f"Pipeline Summary: You have screened {total} candidate(s) across {len(history)} upload event(s). "
            f"{len(shortlisted)} candidate(s) are Shortlisted (score >= {SNS_SHORTLIST_THRESHOLD}%), with an average "
            f"match score of {avg_score}%. Top applicant right now is {top['candidate_name']} ({top['match_score']}% for {top['target_role']}).",
            referenced,
        )

    # 2. Top / Shortlisted candidates
    if any(k in q for k in ("top", "best", "shortlist", "rank", "recommend", "hire")):
        ranked = sorted(candidates, key=lambda c: float(c.get("match_score", 0)), reverse=True)[:5]
        lines = [f"Top {len(ranked)} Ranked Candidates:"]
        for idx, c in enumerate(ranked, start=1):
            referenced.append(c["candidate_name"])
            skills_preview = ", ".join(c.get("matched_skills", [])[:4]) or "N/A"
            lines.append(
                f"{idx}. {c['candidate_name']} — {c['match_score']}% ({c['status']}) | Role: {c['target_role']} | Key Skills: {skills_preview}"
            )
        return "\n".join(lines), referenced

    # 3. Compare top 2 candidates
    if "compare" in q:
        ranked = sorted(candidates, key=lambda c: float(c.get("match_score", 0)), reverse=True)[:2]
        if len(ranked) < 2:
            return "You need at least 2 screened candidates in your pipeline to run a side-by-side comparison.", []
        a, b = ranked[0], ranked[1]
        referenced.extend([a["candidate_name"], b["candidate_name"]])
        return (
            f"Comparison of Top 2 Candidates:\n"
            f"• {a['candidate_name']}: {a['match_score']}% ({a['status']}), {a['experience_years']} yrs exp, "
            f"Matched: {', '.join(a.get('matched_skills', [])[:5])}\n"
            f"• {b['candidate_name']}: {b['match_score']}% ({b['status']}), {b['experience_years']} yrs exp, "
            f"Matched: {', '.join(b.get('matched_skills', [])[:5])}\n"
            f"Recommendation: {a['candidate_name']} leads by {round(float(a['match_score']) - float(b['match_score']), 1)} points.",
            referenced,
        )

    # 4. Missing skills / gaps analysis
    if any(k in q for k in ("missing", "gap", "weak", "lack")):
        gap_counts = {}
        for c in candidates:
            for sk in c.get("missing_skills", []):
                gap_counts[sk] = gap_counts.get(sk, 0) + 1
        if not gap_counts:
            return "Great news — no recurring skill gaps were flagged across your current candidate pool.", []
        top_gaps = sorted(gap_counts.items(), key=lambda x: x[1], reverse=True)[:5]
        gap_text = ", ".join(f"{sk} ({cnt} candidates)" for sk, cnt in top_gaps)
        return f"Most frequent missing skills across your {total} screened resumes: {gap_text}.", []

    # 5. Lookup specific candidate by name
    for c in candidates:
        name = c.get("candidate_name", "")
        if name and name.lower() in q:
            referenced.append(name)
            return (
                f"Candidate Profile — {name} ({c['status']}, {c['match_score']}%):\n"
                f"• Target Role: {c['target_role']} | Experience: {c['experience_years']} yrs | Education: {c['education']}\n"
                f"• Matched Skills: {', '.join(c.get('matched_skills', [])) or 'None'}\n"
                f"• Missing Skills: {', '.join(c.get('missing_skills', [])) or 'None'}\n"
                f"• AI Insight: {c.get('ai_summary', '')}",
                referenced,
            )

    # 6. Skill search ("who knows python and aws?")
    detected_skills = extract_skills_from_text(query)
    if detected_skills:
        matches = []
        for c in candidates:
            cand_skills = set(c.get("extracted_skills", []))
            overlap = [s for s in detected_skills if s in cand_skills]
            if overlap:
                matches.append((len(overlap), float(c.get("match_score", 0)), c, overlap))
        matches.sort(key=lambda item: (item[0], item[1]), reverse=True)
        if not matches:
            return f"No candidates in your current pool matched: {', '.join(detected_skills)}.", []
        lines = [f"Candidates matching {', '.join(detected_skills)}:"]
        for _, _, c, overlap in matches[:5]:
            referenced.append(c["candidate_name"])
            lines.append(
                f"• {c['candidate_name']} ({c['match_score']}%, {c['status']}) — has {', '.join(overlap)}"
            )
        return "\n".join(lines), referenced

    # 7. Default helpful guide
    return (
        f"I can help you evaluate your {total} stored candidate(s) (avg score {avg_score}%). Try asking:\n"
        "• 'Who are the top shortlisted candidates?'\n"
        "• 'Find candidates with AWS and Python'\n"
        "• 'Compare my top 2 candidates'\n"
        "• 'What skills are missing across applicants?'\n"
        "• 'Give me pipeline stats'",
        [],
    )


# ------------------------------------------------------------------------------
# 8. Frontend Page Routes (HTML templates inside templates/)
# ------------------------------------------------------------------------------
@app.route("/")
def home_page():
    return render_template("index.html")


@app.route("/login")
def login_page():
    return render_template("login.html")


@app.route("/register")
def register_page():
    return render_template("register.html")


@app.route("/dashboard")
def dashboard_page():
    return render_template("dashboard.html")


# ------------------------------------------------------------------------------
# 9. Health & AWS Integration Diagnostics Endpoints
# ------------------------------------------------------------------------------
@app.route("/health", methods=["GET"])
def health_check():
    """EC2 / Load Balancer health check endpoint."""
    return jsonify({
        "status": "healthy",
        "service": "ResumeIQ",
        "storage_mode": STORAGE_MODE,
        "aws_region": AWS_REGION,
        "timestamp": utc_now_iso(),
    }), 200


@app.route("/api/aws/status", methods=["GET"])
@token_required
def aws_status():
    """Verify live AWS IAM, DynamoDB tables, and Amazon SNS connectivity via Boto3."""
    if STORAGE_MODE != "aws":
        return jsonify({
            "storage_mode": "local",
            "iam": {"connected": False, "note": "Running in local JSON fallback mode."},
            "dynamodb": {"connected": False, "tables": {}},
            "sns": {"configured": bool(SNS_TOPIC_ARN), "topic_arn": SNS_TOPIC_ARN},
        }), 200

    iam_info = {"connected": False}
    try:
        identity = sts_client.get_caller_identity()
        iam_info = {
            "connected": True,
            "account": identity.get("Account"),
            "arn": identity.get("Arn"),
        }
    except Exception as exc:
        iam_info = {"connected": False, "error": str(exc)}

    table_status = {}
    for label, tbl in [
        ("users", users_table),
        ("candidates", candidates_table),
        ("history", history_table),
        ("chat", chat_table),
    ]:
        try:
            tbl.load()
            table_status[tbl.table_name] = tbl.table_status
        except Exception as exc:
            table_status[tbl.table_name] = f"ERROR: {exc}"

    sns_info = {"configured": bool(SNS_TOPIC_ARN), "topic_arn": SNS_TOPIC_ARN, "reachable": False}
    if SNS_TOPIC_ARN:
        try:
            sns_client.get_topic_attributes(TopicArn=SNS_TOPIC_ARN)
            sns_info["reachable"] = True
        except Exception as exc:
            sns_info["error"] = str(exc)

    return jsonify({
        "storage_mode": "aws",
        "aws_region": AWS_REGION,
        "iam": iam_info,
        "dynamodb": {"tables": table_status},
        "sns": sns_info,
    }), 200


# ------------------------------------------------------------------------------
# 10. Authentication Endpoints (JWT + bcrypt + DynamoDB)
# ------------------------------------------------------------------------------
@app.route("/api/auth/register", methods=["POST"])
def register():
    data = request.get_json(silent=True) or {}
    full_name = (data.get("full_name") or "").strip()
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""
    company = (data.get("company") or "Talent Team").strip()
    role = (data.get("role") or "recruiter").strip()

    if not full_name or not email or not password:
        return jsonify({"error": "Full name, email, and password are required."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if "@" not in email:
        return jsonify({"error": "Please enter a valid email address."}), 400

    try:
        existing = db_get_user(email)
        if existing:
            return jsonify({"error": "An account with this email already exists."}), 409

        user_item = {
            "email": email,
            "user_id": str(uuid.uuid4()),
            "full_name": full_name,
            "company": company,
            "role": role,
            "password_hash": hash_password(password),
            "sns_subscribed": False,
            "created_at": utc_now_iso(),
        }
        db_put_user(user_item)
        token = generate_jwt(user_item)

        return jsonify({
            "message": "Registration successful.",
            "token": token,
            "user": {
                "user_id": user_item["user_id"],
                "full_name": user_item["full_name"],
                "email": user_item["email"],
                "company": user_item["company"],
                "role": user_item["role"],
            },
        }), 201
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/auth/login", methods=["POST"])
def login():
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    try:
        user = db_get_user(email)
        if not user or not verify_password(password, user.get("password_hash", "")):
            return jsonify({"error": "Invalid email or password."}), 401

        token = generate_jwt(user)
        return jsonify({
            "message": "Login successful.",
            "token": token,
            "user": {
                "user_id": user["user_id"],
                "full_name": user["full_name"],
                "email": user["email"],
                "company": user.get("company", ""),
                "role": user.get("role", "recruiter"),
            },
        }), 200
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/auth/me", methods=["GET"])
@token_required
def current_user_profile():
    return jsonify({"user": request.current_user}), 200


# ------------------------------------------------------------------------------
# 11. Resume Screening, Candidates & Upload History Endpoints
# ------------------------------------------------------------------------------
@app.route("/api/roles", methods=["GET"])
def list_roles():
    roles = list(ROLE_PROFILES.keys()) + ["Custom Job Description"]
    return jsonify({"roles": roles, "profiles": ROLE_PROFILES}), 200


@app.route("/api/resumes/analyze", methods=["POST"])
@token_required
def analyze_resume():
    """Parse an uploaded resume file (or pasted text), score it, store in DynamoDB, and trigger SNS if shortlisted."""
    started = time.perf_counter()
    recruiter_email = request.current_user["sub"]

    target_role = (request.form.get("target_role") or "Cloud / AWS Engineer").strip()
    custom_jd = request.form.get("custom_jd") or ""
    pasted_text = (request.form.get("resume_text") or "").strip()
    uploaded_file = request.files.get("resume")

    try:
        if uploaded_file and uploaded_file.filename:
            resume_text, file_type = extract_text_from_upload(uploaded_file)
            filename = uploaded_file.filename
            uploaded_file.seek(0, os.SEEK_END)
            file_size_kb = round(max(uploaded_file.tell() / 1024.0, 0.1), 1)
        elif pasted_text:
            resume_text = pasted_text
            file_type = "TEXT"
            filename = "pasted_resume.txt"
            file_size_kb = round(max(len(pasted_text.encode("utf-8")) / 1024.0, 0.1), 1)
        else:
            return jsonify({"error": "Please upload a PDF/DOCX/TXT file or paste resume text."}), 400

        if len(resume_text) < 25:
            return jsonify({"error": "Could not extract enough readable text from the resume."}), 400

        analysis = evaluate_resume(resume_text, filename, target_role, custom_jd)
        candidate_id = str(uuid.uuid4())
        now_iso = utc_now_iso()
        processing_ms = int((time.perf_counter() - started) * 1000)

        # Trigger Amazon SNS automatically when candidate meets shortlist threshold
        sns_result = {"sent": False, "reason": "Score below shortlist threshold."}
        if analysis["match_score"] >= SNS_SHORTLIST_THRESHOLD:
            sns_subject = f"ResumeIQ Shortlist Alert: {analysis['candidate_name']} ({analysis['match_score']}%)"
            sns_body = (
                f"Candidate Shortlisted via ResumeIQ\n"
                f"------------------------------------\n"
                f"Candidate: {analysis['candidate_name']} ({analysis['candidate_email']})\n"
                f"Target Role: {target_role}\n"
                f"Match Score: {analysis['match_score']}%\n"
                f"Experience: {analysis['experience_years']} years\n"
                f"Matched Skills: {', '.join(analysis['matched_skills'])}\n"
                f"Screened By: {recruiter_email}\n"
                f"Timestamp: {now_iso}\n"
            )
            sns_result = send_sns_alert(sns_subject, sns_body)

        candidate_item = {
            "recruiter_email": recruiter_email,
            "candidate_id": candidate_id,
            "filename": filename,
            "created_at": now_iso,
            "updated_at": now_iso,
            "recruiter_notes": "",
            "sns_notified": sns_result.get("sent", False),
            **analysis,
        }
        db_put_candidate(candidate_item)

        history_item = {
            "recruiter_email": recruiter_email,
            "upload_id": f"{now_iso}#{candidate_id}",
            "candidate_id": candidate_id,
            "candidate_name": analysis["candidate_name"],
            "filename": filename,
            "file_size_kb": file_size_kb,
            "file_type": file_type,
            "target_role": target_role,
            "match_score": analysis["match_score"],
            "status": analysis["status"],
            "processing_ms": processing_ms,
            "sns_notified": sns_result.get("sent", False),
            "uploaded_at": now_iso,
        }
        db_put_history(history_item)

        return jsonify({
            "message": "Resume parsed and evaluated successfully.",
            "candidate": candidate_item,
            "history_entry": history_item,
            "sns": sns_result,
        }), 201

    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        return jsonify({"error": f"AWS service error: {exc}"}), 500


@app.route("/api/candidates", methods=["GET"])
@token_required
def list_candidates():
    recruiter_email = request.current_user["sub"]
    try:
        candidates = db_list_candidates(recruiter_email)
        return jsonify({"candidates": candidates}), 200
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/candidates/<candidate_id>", methods=["GET"])
@token_required
def get_candidate(candidate_id):
    recruiter_email = request.current_user["sub"]
    candidate = db_get_candidate(recruiter_email, candidate_id)
    if not candidate:
        return jsonify({"error": "Candidate not found."}), 404
    return jsonify({"candidate": candidate}), 200


@app.route("/api/candidates/<candidate_id>", methods=["PATCH"])
@token_required
def update_candidate(candidate_id):
    recruiter_email = request.current_user["sub"]
    data = request.get_json(silent=True) or {}
    new_status = data.get("status")
    notes = data.get("recruiter_notes")

    if new_status not in ("Shortlisted", "Needs Review", "Not Fit"):
        return jsonify({"error": "Status must be 'Shortlisted', 'Needs Review', or 'Not Fit'."}), 400

    updated = db_update_candidate_status(recruiter_email, candidate_id, new_status, notes)
    if not updated:
        return jsonify({"error": "Candidate not found."}), 404
    return jsonify({"message": "Candidate updated.", "candidate": updated}), 200


@app.route("/api/candidates/<candidate_id>", methods=["DELETE"])
@token_required
def delete_candidate(candidate_id):
    recruiter_email = request.current_user["sub"]
    db_delete_candidate(recruiter_email, candidate_id)
    return jsonify({"message": "Candidate removed from DynamoDB."}), 200


@app.route("/api/history", methods=["GET"])
@token_required
def list_history():
    recruiter_email = request.current_user["sub"]
    try:
        history = db_list_history(recruiter_email)
        return jsonify({"history": history}), 200
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


# ------------------------------------------------------------------------------
# 12. Amazon SNS Manual Alert & Email Subscription Endpoints
# ------------------------------------------------------------------------------
@app.route("/api/sns/notify", methods=["POST"])
@token_required
def manual_sns_notify():
    recruiter_email = request.current_user["sub"]
    data = request.get_json(silent=True) or {}
    candidate_id = data.get("candidate_id")

    candidate = db_get_candidate(recruiter_email, candidate_id) if candidate_id else None
    if not candidate:
        return jsonify({"error": "Candidate not found."}), 404

    subject = f"ResumeIQ Candidate Review: {candidate['candidate_name']} ({candidate['match_score']}%)"
    body = (
        f"Recruiter Alert from ResumeIQ\n"
        f"Candidate: {candidate['candidate_name']} ({candidate['candidate_email']})\n"
        f"Role: {candidate['target_role']}\n"
        f"Score: {candidate['match_score']}% | Status: {candidate['status']}\n"
        f"Summary: {candidate['ai_summary']}\n"
        f"Triggered By: {recruiter_email}\n"
    )
    result = send_sns_alert(subject, body)
    status_code = 200 if result.get("sent") else 400
    return jsonify(result), status_code


@app.route("/api/sns/subscribe", methods=["POST"])
@token_required
def sns_subscribe():
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or request.current_user["sub"]).strip().lower()
    result = subscribe_email_to_sns(email)
    status_code = 200 if result.get("subscribed") else 400
    return jsonify(result), status_code


# ------------------------------------------------------------------------------
# 13. Recruiter AI Chatbot Endpoints
# ------------------------------------------------------------------------------
@app.route("/api/chat/history", methods=["GET"])
@token_required
def get_chat_history():
    recruiter_email = request.current_user["sub"]
    messages = db_list_chat(recruiter_email)
    return jsonify({"messages": messages}), 200


@app.route("/api/chat", methods=["POST"])
@token_required
def chat_with_assistant():
    recruiter_email = request.current_user["sub"]
    data = request.get_json(silent=True) or {}
    user_message = (data.get("message") or "").strip()

    if not user_message:
        return jsonify({"error": "Message cannot be empty."}), 400

    candidates = db_list_candidates(recruiter_email)
    history = db_list_history(recruiter_email)
    reply_text, referenced = generate_chatbot_reply(user_message, candidates, history)

    now_user = utc_now_iso()
    user_entry = {
        "recruiter_email": recruiter_email,
        "message_id": f"{now_user}#01#{uuid.uuid4().hex[:8]}",
        "sender": "user",
        "message": user_message,
        "referenced_candidates": [],
        "created_at": now_user,
    }
    now_bot = utc_now_iso()
    bot_entry = {
        "recruiter_email": recruiter_email,
        "message_id": f"{now_bot}#02#{uuid.uuid4().hex[:8]}",
        "sender": "assistant",
        "message": reply_text,
        "referenced_candidates": referenced,
        "created_at": now_bot,
    }

    db_put_chat(user_entry)
    db_put_chat(bot_entry)

    return jsonify({"user_message": user_entry, "assistant_message": bot_entry}), 200


@app.route("/api/chat/history", methods=["DELETE"])
@token_required
def clear_chat_history():
    recruiter_email = request.current_user["sub"]
    db_clear_chat(recruiter_email)
    return jsonify({"message": "Chat history cleared."}), 200


# ------------------------------------------------------------------------------
# 14. Application Entrypoint (EC2 & Local Development)
# ------------------------------------------------------------------------------
if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    debug_mode = os.getenv("FLASK_ENV", "production").lower() == "development"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
