# ResumeIQ — Complete Project Documentation

## 1. Project Overview & Problem Statement
Recruiters routinely receive thousands of resumes per hiring cycle. Manual screening is slow, repetitive, inconsistent, and prone to human oversight. Traditional hiring tools often lack real-time parsing, centralized candidate audit history, automated notifications, and conversational recruiter insights.

**ResumeIQ** is a cloud-based, AI-driven resume screening and candidate evaluation platform built with **Python Flask** and **AWS (Boto3)**. It enables recruiters to:
1. Register and log in securely using **bcrypt** password hashing and **HS256 JWT** authentication.
2. Upload resumes in **PDF, DOCX, or TXT** format (or paste resume text) and benchmark them against preset engineering roles or custom job descriptions.
3. Automatically parse candidate contact details, experience, education, certifications, and 60+ normalized technical/soft skills, generating a weighted **0–100% Match Score**, strengths, and skill gaps.
4. Store users, candidate evaluations, upload history, and chatbot transcripts in **Amazon DynamoDB**.
5. Dispatch instant **Amazon SNS** email alerts whenever a candidate meets the shortlist threshold (`>= 75%`) or when triggered manually.
6. Query, rank, compare, and inspect applicants using an interactive **AI Recruiter Assistant Chatbot**.

---

## 2. Folder Structure
Strict adherence to single-file Python backend and template-embedded frontend assets (no `static/` directory):

```text
ai-resume-screening-platform/
├── app.py                  # Complete Flask backend, JWT/bcrypt auth, NLP parser, chatbot & Boto3 AWS logic
├── requirements.txt        # Python dependencies (Flask, boto3, bcrypt, PyJWT, pypdf, python-docx, gunicorn)
├── .env.example            # Environment variables template
├── README.md               # Quick-start guide
├── DOCUMENTATION.md        # Full technical & AWS setup documentation
└── templates/
    ├── index.html          # Landing page (embedded CSS + JS)
    ├── login.html          # Recruiter sign-in page (embedded CSS + JS)
    ├── register.html       # Recruiter registration page (embedded CSS + JS)
    └── dashboard.html      # Interactive dashboard, screener, history, AWS diagnostics & chatbot (embedded CSS + JS)
```

---

## 3. System Architecture (AWS)

```text
+--------------------+        HTTPS / HTTP        +-----------------------------------+
|  Recruiter Browser | <------------------------> |  Amazon EC2 (Ubuntu / AL2023)     |
|  HTML / CSS / JS   |                            |  Nginx -> Gunicorn -> Flask       |
+--------------------+                            |  (app.py + Boto3 + JWT + bcrypt)  |
                                                  +-----------------+-----------------+
                                                                    |
                                         Authenticated via AWS IAM Role (STS)
                                            /                       |                       \
                                           v                        v                        v
                            +-------------------+     +-----------------------+     +-----------------+
                            |  Amazon DynamoDB  |     |      Amazon SNS       |     |     AWS IAM     |
                            |  4 Managed Tables |     |  Shortlist Email      |     |  Least-Privilege|
                            |  (NoSQL Storage)  |     |  Topic Notifications  |     |  EC2 Role       |
                            +-------------------+     +-----------------------+     +-----------------+
```

---

## 4. DynamoDB Database Design

ResumeIQ uses **4 dedicated Amazon DynamoDB tables** designed for zero-GSI, high-speed `Query` and `GetItem` operations partitioned by recruiter:

| # | Table Name | Partition Key (Type) | Sort Key (Type) | Purpose & Stored Attributes |
|---|---|---|---|---|
| 1 | `ResumeIQ_Users` | `email` (`String`) | *None* | Stores recruiter accounts: `user_id`, `full_name`, `company`, `role`, `password_hash` (bcrypt), `sns_subscribed`, `created_at`. |
| 2 | `ResumeIQ_Candidates` | `recruiter_email` (`String`) | `candidate_id` (`String`) | Stores parsed candidate profiles & scores: `candidate_name`, `candidate_email`, `phone`, `target_role`, `match_score`, `status`, `experience_years`, `education`, `extracted_skills`, `matched_skills`, `missing_skills`, `strengths`, `gaps`, `ai_summary`, `filename`, `sns_notified`, `created_at`. |
| 3 | `ResumeIQ_UploadHistory` | `recruiter_email` (`String`) | `upload_id` (`String`) | Chronological upload audit trail (`upload_id` = `<ISO_UTC>#<candidate_id>`): `filename`, `file_type`, `file_size_kb`, `target_role`, `match_score`, `processing_ms`, `sns_notified`, `uploaded_at`. |
| 4 | `ResumeIQ_ChatHistory` | `recruiter_email` (`String`) | `message_id` (`String`) | Persistent recruiter chatbot transcript (`message_id` = `<ISO_UTC>#<seq>#<hex>`): `sender` (`user`/`assistant`), `message`, `referenced_candidates`, `created_at`. |

### How to Create the DynamoDB Tables Manually in AWS Console
Repeat these steps in the **AWS Management Console** (ensure your selected region matches `AWS_REGION` in `.env`, e.g., `us-east-1`):

1. Open **Amazon DynamoDB** in the AWS Console and click **Tables** -> **Create table**.
2. **Table 1 — `ResumeIQ_Users`**:
   - **Table name**: `ResumeIQ_Users`
   - **Partition key**: `email` (Data type: `String`)
   - **Sort key**: Leave blank
   - **Table settings**: `Default settings` (On-demand or Free Tier Provisioned) -> Click **Create table**.
3. **Table 2 — `ResumeIQ_Candidates`**:
   - **Table name**: `ResumeIQ_Candidates`
   - **Partition key**: `recruiter_email` (Data type: `String`)
   - **Sort key**: `candidate_id` (Data type: `String`)
   - Click **Create table**.
4. **Table 3 — `ResumeIQ_UploadHistory`**:
   - **Table name**: `ResumeIQ_UploadHistory`
   - **Partition key**: `recruiter_email` (Data type: `String`)
   - **Sort key**: `upload_id` (Data type: `String`)
   - Click **Create table**.
5. **Table 4 — `ResumeIQ_ChatHistory`**:
   - **Table name**: `ResumeIQ_ChatHistory`
   - **Partition key**: `recruiter_email` (Data type: `String`)
   - **Sort key**: `message_id` (Data type: `String`)
   - Click **Create table**.

### How `app.py` Connects to DynamoDB via Boto3
In `app.py`, Boto3 initializes the DynamoDB resource and connects directly to all four tables:
```python
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
users_table = dynamodb.Table(DYNAMODB_USERS_TABLE)
candidates_table = dynamodb.Table(DYNAMODB_CANDIDATES_TABLE)
history_table = dynamodb.Table(DYNAMODB_HISTORY_TABLE)
chat_table = dynamodb.Table(DYNAMODB_CHAT_TABLE)
```
All numeric floats are automatically converted to `decimal.Decimal` before `put_item()` and converted back for JSON API responses.

---

## 5. Amazon SNS Setup (Real-Time Shortlist Notifications)

1. Open **Amazon SNS** in the AWS Console -> **Topics** -> **Create topic**.
2. Select **Standard** type, name it `ResumeIQ-Alerts`, and click **Create topic**.
3. Copy the **Topic ARN** (e.g., `arn:aws:sns:us-east-1:123456789012:ResumeIQ-Alerts`) and paste it into `.env` as `SNS_TOPIC_ARN`.
4. Click **Create subscription**:
   - **Protocol**: `Email`
   - **Endpoint**: Your recruiter email address
   - Check your inbox and click **Confirm subscription** in the AWS confirmation email.
5. You can also subscribe additional emails directly from the **AWS & SNS** tab inside the ResumeIQ dashboard.

---

## 6. AWS IAM Configuration (Least-Privilege Security)

### Option A: Recommended for Amazon EC2 (IAM Instance Role)
1. Open **AWS IAM** -> **Policies** -> **Create policy** -> **JSON** tab and paste:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ResumeIQDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Query",
        "dynamodb:BatchWriteItem",
        "dynamodb:DescribeTable"
      ],
      "Resource": [
        "arn:aws:dynamodb:*:*:table/ResumeIQ_Users",
        "arn:aws:dynamodb:*:*:table/ResumeIQ_Candidates",
        "arn:aws:dynamodb:*:*:table/ResumeIQ_UploadHistory",
        "arn:aws:dynamodb:*:*:table/ResumeIQ_ChatHistory"
      ]
    },
    {
      "Sid": "ResumeIQSNSAccess",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:Subscribe",
        "sns:GetTopicAttributes"
      ],
      "Resource": "arn:aws:sns:*:*:ResumeIQ-Alerts"
    },
    {
      "Sid": "ResumeIQIdentityCheck",
      "Effect": "Allow",
      "Action": "sts:GetCallerIdentity",
      "Resource": "*"
    }
  ]
}
```
2. Name the policy `ResumeIQ-App-Policy`.
3. Go to **IAM** -> **Roles** -> **Create role** -> **AWS service** -> **EC2**, attach `ResumeIQ-App-Policy`, and name the role `ResumeIQ-EC2-Role`.
4. Attach `ResumeIQ-EC2-Role` to your EC2 instance (**Actions** -> **Security** -> **Modify IAM role**). With an IAM role attached, you do **not** need `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in `.env`.

### Option B: Local Development (IAM User)
Create an IAM user with `ResumeIQ-App-Policy`, generate an Access Key, and run `aws configure` (or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in `.env`).

---

## 7. Amazon EC2 Deployment Guide

1. **Launch EC2 Instance**:
   - AMI: **Ubuntu Server 24.04 LTS** or **Amazon Linux 2023** (`t2.micro` or `t3.small`).
   - Security Group Inbound Rules:
     - `SSH (22)` from your IP
     - `HTTP (80)` from `0.0.0.0/0` (if using Nginx)
     - `Custom TCP (5000)` from `0.0.0.0/0` (for direct Flask/Gunicorn testing)
   - Attach the `ResumeIQ-EC2-Role` IAM role.

2. **Install Dependencies on EC2 (Ubuntu)**:
```bash
sudo apt update && sudo apt install -y python3 python3-pip python3-venv nginx
mkdir -p ~/resumeiq && cd ~/resumeiq
# Upload or clone the project files into ~/resumeiq
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
nano .env  # Set JWT_SECRET_KEY, AWS_REGION, SNS_TOPIC_ARN, STORAGE_MODE=aws
```

3. **Run with Gunicorn**:
```bash
gunicorn -w 4 -b 0.0.0.0:5000 app:app
```

4. **Optional Production Systemd Service (`/etc/systemd/system/resumeiq.service`)**:
```ini
[Unit]
Description=ResumeIQ Gunicorn Service
After=network.target

[Service]
User=ubuntu
WorkingDirectory=/home/ubuntu/resumeiq
Environment="PATH=/home/ubuntu/resumeiq/venv/bin"
ExecStart=/home/ubuntu/resumeiq/venv/bin/gunicorn -w 4 -b 0.0.0.0:5000 app:app
Restart=always

[Install]
WantedBy=multi-user.target
```
Enable and start:
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now resumeiq
```

---

## 8. API Reference

| Method | Endpoint | Auth | Description |
|---|---|---|---|
| `GET` | `/health` | Public | EC2/ALB health check |
| `POST` | `/api/auth/register` | Public | Register recruiter (bcrypt + JWT) |
| `POST` | `/api/auth/login` | Public | Authenticate recruiter & issue JWT |
| `GET` | `/api/auth/me` | JWT | Return current recruiter claims |
| `GET` | `/api/roles` | Public | List benchmark job roles & skill criteria |
| `POST` | `/api/resumes/analyze` | JWT | Parse PDF/DOCX/TXT or text, score, save to DynamoDB & trigger SNS |
| `GET` | `/api/candidates` | JWT | List recruiter's screened candidates |
| `GET/PATCH/DELETE` | `/api/candidates/<id>` | JWT | Inspect, update status, or delete candidate |
| `GET` | `/api/history` | JWT | Fetch upload audit history from DynamoDB |
| `POST` | `/api/sns/notify` | JWT | Manually send SNS email alert for a candidate |
| `POST` | `/api/sns/subscribe` | JWT | Subscribe an email to the Amazon SNS topic |
| `GET/POST/DELETE` | `/api/chat` & `/api/chat/history` | JWT | Interactive AI recruiter chatbot backed by DynamoDB |
| `GET` | `/api/aws/status` | JWT | Live IAM, DynamoDB table & SNS diagnostics |

---

## 9. Reusable Master Prompt (Reference)
> Build a scalable, cloud-native AI Resume Screening & Candidate Evaluation platform using Python Flask in a single `app.py` backend and responsive HTML/CSS/JS templates inside `templates/` (without a `static/` folder). Implement JWT and bcrypt authentication, multi-format resume parsing (PDF, DOCX, TXT), weighted role matching, an interactive recruiter dashboard with upload history and an AI assistant chatbot, and Boto3 integration for Amazon DynamoDB (4 purpose-built tables), Amazon SNS alerts, AWS IAM roles, and Amazon EC2 deployment.
