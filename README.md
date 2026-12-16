# ResumeIQ — AI Resume Screening & Candidate Evaluation Platform on AWS

A beginner-friendly, full-stack cloud application built with **Python Flask**, **Boto3**, **JWT + bcrypt**, **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, and **Amazon EC2**.

## Quick Start (Local Demo Mode — No AWS Account Needed Yet)

1. Create and activate a Python virtual environment:
   ```bash
   python -m venv venv
   # Windows PowerShell:
   .\venv\Scripts\Activate.ps1
   # macOS / Linux:
   source venv/bin/activate
   ```
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
3. Configure `.env` for local testing:
   ```bash
   cp .env.example .env
   # Open .env and set:
   # STORAGE_MODE=local
   ```
4. Start the server:
   ```bash
   python app.py
   ```
5. Open `http://localhost:5000` in your browser, register a recruiter account, load the sample resume, and test the dashboard & chatbot.

## Running with Live AWS (DynamoDB + SNS + IAM + EC2)

1. Set `STORAGE_MODE=aws` in `.env`.
2. Create the 4 DynamoDB tables (`ResumeIQ_Users`, `ResumeIQ_Candidates`, `ResumeIQ_UploadHistory`, `ResumeIQ_ChatHistory`) and the `ResumeIQ-Alerts` SNS topic.
3. Follow the complete step-by-step instructions in [DOCUMENTATION.md](DOCUMENTATION.md).
