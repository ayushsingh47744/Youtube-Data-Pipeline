# TubeInsights V3

Run from the folder containing app.py. Keep the .streamlit folder so the dark theme loads. Save your previous dashboard separately. No AWS pipeline edits are needed.

## Windows PowerShell

Use your activated virtual environment. If you created venv in dashboard, run these commands in dashboard after copying the extracted contents there.

```powershell
python -m pip install -r requirements.txt
python -m streamlit run app.py
```

The dashboard uses the existing AWS profile, Sydney region, V2 Gold tables and Athena result bucket. To explore with synthetic data only, set $env:TUBE_DEMO="1" before starting. Use Remove-Item Env:TUBE_DEMO and restart to leave demo mode.

## AI Assistant

Create .streamlit/secrets.toml beside config.toml on your laptop. Enter your own Gemini key locally.

```toml
GEMINI_API_KEY = "replace-with-your-key"
GEMINI_MODEL = "gemini-flash-latest"
```

Restart Streamlit. Open AI Assistant, choose the report, region and Gemini mode. Pick a suggestion or type your question. You can change the model to a generateContent-compatible model available to your key. Local rankings work without a key. A failed model request is labelled as a local fallback. Each question stands alone. Only the current question and data under “What the assistant can see” are sent to Google when you use Gemini. Review that summary first. Model answers may be inaccurate. Verify against the chart before quoting. API usage may incur charges.

## Pipeline

Uses the latest Standard execution of yt-data-pipeline-step-function in ap-southeast-2. Uses the AWS profile account automatically. To override the workflow, set STATE_MACHINE_ARN in the environment before launch. These are read operations for the dashboard identity, separate from your workflow execution role.

- states:ListExecutions for your state machine
- states:GetExecutionHistory for its execution ARNs
- glue:GetJobRun for yt-data-pipeline-brozne-to-silver and yt-data-pipeline-silver-to-gold
- Existing Athena, Glue catalog and S3 access for the V2 analytics queries

The Pipeline tab refreshes every 60 seconds while open unless paused. Check now forces a refresh. Missing access shows a warning. The monitor does not run or modify jobs. Glue details appear when a workflow step returns a job ID. Quality details come from the Lambda result, including any sample size limits. A zero-file workflow call shows Review even if separate S3 invocations wrote data. Check CloudWatch to verify those writes. No Streamlit dashboard can fix stale or duplicate source rows. Data health compares Gold trending dates, not pipeline run time.

## Hosting

Keep this app private while it exposes operational data. Do not commit secrets.toml, .env, credentials or venv. For Streamlit Community Cloud use dashboard/app.py if installed under dashboard, put the dark theme config in the repo-root .streamlit/config.toml and use the hosting service's private secrets settings. Your laptop AWS profile does not transfer with GitHub. Use a dedicated restricted identity, restrict viewer access, and review usage costs before sharing. No credentials are bundled.
