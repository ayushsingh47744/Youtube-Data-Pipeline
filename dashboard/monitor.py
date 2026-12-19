"""Read-only monitor for the Standard Step Functions workflow."""
import json
import os
from datetime import datetime, timezone, timedelta
import streamlit as st

REGION = "ap-southeast-2"
WORKFLOW = "yt-data-pipeline-step-function"
STEPS = [
    ("IngestFromYouTubeAPI","YouTube ingestion","Lambda"),
    ("TransformReferenceData","Reference transform","Lambda"),
    ("RunBronzeToSilverGlueJob","Bronze to Silver","Glue"),
    ("RunDataQualityChecks","Quality checks","Lambda"),
    ("RunSilverToGoldGlueJob","Silver to Gold","Glue"),
    ("NotifySuccess","Success notification","SNS")]
JOBS = {"RunBronzeToSilverGlueJob":"yt-data-pipeline-brozne-to-silver",
        "RunSilverToGoldGlueJob":"yt-data-pipeline-silver-to-gold"}
def parse_events(run,events):
    status={}
    jobs={}
    issues=[]
    dq={}
    ing={}
    failed=False
    warned=False
    for e in events:
        if "stateEnteredEventDetails" in e:
            name=e["stateEnteredEventDetails"]["name"]
            status[name]="Running"
            if name.startswith("Notify") and name.endswith("Failure"):
                failed=True
                issues.append(name)
        if "stateExitedEventDetails" not in e: continue
        info=e["stateExitedEventDetails"]
        name=info["name"]
        status[name]="Complete"
        try: out=json.loads(info.get("output") or "{}")
        except (TypeError,ValueError): out={}
        if not isinstance(out,dict):continue
        if name=="IngestFromYouTubeAPI":
            ing=out.get("ingestion_result",{}).get("Payload",{}).get("results",{})
            if ing.get("failed"):
                status[name]="Partial"
                warned=True
                issues.append("Ingestion reported one or more failed requests.")
        if name=="TransformReferenceData":
            ref=out.get("reference_result",{}).get("Payload",{})
            if ref.get("errors"):
                status[name]="Errors"
                warned=True
                issues.append("Reference conversion reported errors.")
            elif ref.get("processed")==[]:
                status[name]="No files"
                warned=True
                issues.append("The workflow Lambda handled zero files. Separate S3-triggered writes are not visible here.")
        if name=="RunDataQualityChecks":
            dq=out.get("dq_result",{}).get("Payload",{})
            if dq.get("quality_passed") is False:
                failed=True
                status[name]="Failed"
        if name in JOBS:
            block=out.get("glue_bronze_silver_result" if "Bronze" in name else "glue_gold_result",{})
            if block.get("Id"):jobs[name]=block["Id"]
    raw=run["status"]
    for name in list(status):
        if raw!="RUNNING" and status[name]=="Running": status[name]="Incomplete"
    result="Failed" if failed or raw in ["FAILED","ABORTED","TIMED_OUT"] else "Running" if raw=="RUNNING" else "Review"
    if raw=="SUCCEEDED" and not failed and not warned and dq.get("quality_passed") is True and all(status.get(k)=="Complete" for k,_,_ in STEPS) and ing.get("success"):
        result="Succeeded"
    return dict(result=result,status=status,issues=issues,dq=dq,ing=ing,jobs=jobs)

def duration(s):
    m,s=divmod(int(s),60)
    return f"{m}m {s:02}s"

def snapshot():
    import boto3
    from botocore.config import Config
    session=boto3.Session(region_name=REGION)
    cfg=Config(connect_timeout=4,read_timeout=12,retries={"max_attempts":1})
    sf=session.client("stepfunctions",config=cfg)
    arn=os.getenv("STATE_MACHINE_ARN")
    if not arn:
        acct=session.client("sts",config=cfg).get_caller_identity()["Account"]
        arn=f"arn:aws:states:{REGION}:{acct}:stateMachine:{WORKFLOW}"
    rows=sf.list_executions(stateMachineArn=arn,maxResults=5)["executions"]
    if not rows:return None
    run=rows[0]
    options=dict(executionArn=run["executionArn"],includeExecutionData=True,maxResults=1000)
    history=[]
    while True:
        batch=sf.get_execution_history(**options)
        history.extend(batch["events"])
        if not batch.get("nextToken"):break
        options["nextToken"]=batch["nextToken"]
    state=parse_events(run,history)
    glue=session.client("glue",config=cfg)
    stats={}
    for name,rid in state["jobs"].items():
        try:
            job=glue.get_job_run(JobName=JOBS[name],RunId=rid)["JobRun"]
            stats[name]=job["JobRunState"].title()+" · "+duration(job["ExecutionTime"])
        except Exception:
            stats[name]="Details unavailable"
    return run,state,stats

def sample():
    run=dict(status="SUCCEEDED",startDate=datetime(2026,12,19,7,52,tzinfo=timezone.utc),stopDate=datetime(2026,12,19,7,59,21,tzinfo=timezone.utc))
    state=dict(result="Review",status={k:"Complete" for k,_,_ in STEPS},issues=["The workflow Lambda handled zero files. Separate S3-triggered writes are not visible here."],dq=dict(checks_passed=14,checks_total=14,details=[dict(check="row_count",table="clean_statistics",value=10000)]),ing=dict(success=list(range(10)),failed=[]))
    state["status"]["TransformReferenceData"]="No files"
    return run,state,dict(zip(JOBS,["Succeeded · 2m 59s","Succeeded · 3m 15s"]))

def show(demo,html,esc,title,cards):
    title("Pipeline monitor","Latest execution · Sydney · Read-only AWS access" if not demo else "Illustrative execution · No AWS connection")
    left,right=st.columns([3,1])
    auto=left.toggle("Update every 60 seconds",value=False,disabled=demo)
    right.button("Check now",width="stretch",disabled=demo)
    @st.fragment(run_every="60s" if auto and not demo else None)
    def refresh():
        try: view=sample() if demo else snapshot()
        except Exception as e:
            code=getattr(e,"response",{}).get("Error",{}).get("Code",type(e).__name__)
            st.warning(f"Monitoring unavailable ({code}). Check your AWS profile, workflow name and read permissions in SETUP.md. Analytics can still run.")
            return
        if not view:st.info("No executions found.");return
        run,state,stats=view
        now=datetime.now(timezone.utc)
        dq,ing=state["dq"],state["ing"]
        ist=timezone(timedelta(hours=5,minutes=30))
        started=run["startDate"].astimezone(ist)
        elapsed=(run.get("stopDate",now)-run["startDate"]).total_seconds()
        score=f'{dq["checks_passed"]} / {dq["checks_total"]}' if "checks_passed" in dq and "checks_total" in dq else "—"
        cards([("Outcome",state["result"],"AWS status · "+run["status"]),("Run time",duration(elapsed),started.strftime("%d %b · %H:%M IST")),("Quality checks",score,"Passed / evaluated"),("Ingestion",str(len(ing["success"])) if "success" in ing else "—","Regions reported successful")])
        l,r=st.columns([1.35,1])
        with l:
            s='<div class="panel"><div class="ptitle">Execution stages</div>'
            for key,label,service in STEPS:
                value=state["status"].get(key,"Pending" if run["status"]=="RUNNING" else "Skipped")
                color={"Complete":"#49dcc4","Running":"#87a8ff","Failed":"#ff848c","Skipped":"#98a5bc","Pending":"#98a5bc"}.get(value,"#ffc475")
                s+=f'<div class="stage"><span>{label}</span><span class="small">{service}</span><b style="color:{color}">● &nbsp;{value}</b></div>'
            html(s+"</div>")
        with r:
            html('<div class="panel"><div class="ptitle">Glue jobs</div>'+''.join(f'<div class="pair job"><span>{esc(label)}</span><b>{esc(stats.get(k,"—"))}</b></div>' for k,label,_ in STEPS if k in JOBS)+"</div>")
            for issue in state["issues"]:st.warning(issue)
            if not state["issues"]:st.caption("Only workflow events are shown. Independent S3 triggers require separate verification.")
        details=dq.get("details",[])
        if details:
            with st.expander("Quality details · sampled rows"):
                for check in details:
                    passed=str(check.get("passed","")).lower()
                    icon={"true":"Pass","false":"Fail"}.get(passed,"Info")
                    st.text(f'{icon} · {check.get("table","")} · {check.get("message",check.get("value",""))}')
        st.caption(("Demo preview" if demo else "Checked "+now.astimezone(ist).strftime("%H:%M:%S IST"))+" · Workflow quality checks can cover a sample. A pass does not verify every region.")
    refresh()
