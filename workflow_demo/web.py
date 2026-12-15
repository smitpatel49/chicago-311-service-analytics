"""Loopback-only FastAPI UI; principal is always derived from server session."""
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import secrets
from urllib.parse import urlencode
from uuid import uuid4

from fastapi import FastAPI,Request
from fastapi.responses import HTMLResponse,JSONResponse,RedirectResponse,Response,FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.concurrency import run_in_threadpool

from workflow_demo.auth import Sessions,hash_password,check_password
from workflow_demo.contracts import Problem,EDGES,STATES,CATEGORIES,PRIORITIES
from workflow_demo.guard import exclusive_local_run
from workflow_demo.repository import Settings,ROOT,identity,actor,plain
from workflow_demo.service import Workflow
from workflow_demo import queries

ORIGIN='http://127.0.0.1:8552'
COOKIE='chicago311_demo_session'


class Boundary:
    def __init__(self,app):self.app=app
    async def __call__(self,scope,receive,send):
        if scope['type']!='http':return await self.app(scope,receive,send)
        headers={k.lower():v for k,v in scope['headers']};request_id=secrets.token_hex(8)
        scope.setdefault('state',{})['request_id']=request_id
        async def secured(message):
            if message['type']=='http.response.start':
                message.setdefault('headers',[]).extend([(b'cache-control',b'no-store'),(b'x-content-type-options',b'nosniff'),
                    # Native form POSTs need a non-null same-origin Origin header.
                    # Cross-origin destinations still receive no Referer.
                    (b'referrer-policy',b'same-origin'),(b'x-request-id',request_id.encode()),
                    (b'content-security-policy',b"default-src 'self'; script-src 'self'; style-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")])
            await send(message)
        async def reject(code,message,status):
            await JSONResponse(dict(code=code,message=message,fields={},request_id=request_id),status_code=status)(scope,receive,secured)
        if headers.get(b'host')!=b'127.0.0.1:8552':return await reject('FORBIDDEN','Only the configured loopback host is accepted.',403)
        if scope['method'] not in ('GET','HEAD','POST'):return await reject('FORBIDDEN','Only read and explicit POST actions are supported.',403)
        if scope['method']=='POST':
            if headers.get(b'origin')!=ORIGIN.encode():return await reject('FORBIDDEN','The request origin is not the local demo.',403)
            body=b''
            while True:
                event=await receive()
                if event['type']=='http.disconnect':return
                body+=event.get('body',b'')
                if len(body)>16384:return await reject('VALIDATION','Command body exceeds 16 KiB.',422)
                if not event.get('more_body',False):break
            delivered=False
            async def buffered():
                nonlocal delivered
                if not delivered:delivered=True;return {'type':'http.request','body':body,'more_body':False}
                return await receive()
            await self.app(scope,buffered,secured)
        else:await self.app(scope,receive,secured)


def fields_for(action,data):
    """Visible labeled inputs; no JSON editing or client identity fields."""
    result=[]
    def field(name,label,kind='text',options=None,required=True,maximum=500,value=None):
        result.append(dict(name=name,label=label,kind=kind,options=options,required=required,maximum=maximum,value=value))
    if action=='CREATE':field('summary','Original synthetic summary',maximum=240)
    if action in ('TRIAGE','REOPEN','REOPEN_CANCELED'):
        field('category','Demo category','select',CATEGORIES,value=data.get('case',{}).get('category'))
        field('priority','Priority','select',PRIORITIES,value=data.get('case',{}).get('priority'))
        field('triage_rationale','Classification rationale','textarea')
    if action=='TRIAGE' or (action=='REOPEN_CANCELED' and data['case']['duplicate_disposition']=='UNREVIEWED'):
        field('duplicate_disposition','Duplicate review','select',('NOT_DUPLICATE','DUPLICATE'))
        field('parent_case_id','Existing DEMO parent ID (optional)',required=False,maximum=41)
        field('unlinked_reason','Reason duplicate remains unlinked (optional)','textarea',required=False)
    if action in ('ASSIGN','REASSIGN'):
        field('worker_id','Assign demo Worker','workers',data['workers'])
    if action=='RESOLVE':
        field('resolution_summary','Resolution summary','textarea',maximum=1000)
        field('evidence_ref','Original synthetic evidence reference',maximum=50,value='DEMO-EVIDENCE-'+str(uuid4()))
        field('evidence_note','Original synthetic evidence note','textarea',maximum=1000)
    if action in ('VERIFY_PASS','VERIFY_FAIL'):
        field('resolution_event_id','Current resolution event','hidden',value=data['resolution']['event_id'])
        field('evidence_ref','Reviewed evidence reference','hidden',value=data['resolution']['payload']['evidence_ref'])
    if action=='CANCEL':field('reason_code','Cancellation reason','select',('DUPLICATE','REQUEST_WITHDRAWN','OUT_OF_SCOPE','OTHER'))
    if action=='SET_BLOCK':field('blocked','Blocked flag','select',('true','false'),value='false' if data['case']['blocked'] else 'true')
    return result


def create_app(settings=None,sessions=None):
    settings=settings or Settings.load();sessions=sessions or Sessions();workflow=Workflow(settings)
    app=FastAPI(docs_url=None,redoc_url=None,openapi_url=None,debug=False)
    app.state.settings=settings;app.state.sessions=sessions;app.state.workflow=workflow
    app.add_middleware(Boundary)
    templates=Jinja2Templates(directory=str(Path(__file__).parent/'templates'))
    templates.env.globals.update(STATES=STATES,CATEGORIES=CATEGORIES,PRIORITIES=PRIORITIES)
    app.mount('/static',StaticFiles(directory=str(Path(__file__).parent/'static')),name='static')
    dummy=hash_password(secrets.token_urlsafe(18))

    def session(request,required=False):return sessions.get(request.cookies.get(COOKIE),required)
    def who(request):
        s=session(request,True)
        with settings.connect() as conn:identity(conn,settings);return actor(conn,s.actor_id,locked=False)
    def context(request,**values):
        s=session(request)
        return dict(request=request,session=s,environment_id=settings.environment_id,**values)
    def render(request,name,**values):return templates.TemplateResponse(request=request,name=name,context=context(request,**values))
    def attach(response,s):
        response.set_cookie(COOKIE,s.token,httponly=True,samesite='strict',secure=False,max_age=28800,path='/');return response
    def params(request):
        pairs=list(request.query_params.multi_items())
        if len({k for k,v in pairs})!=len(pairs):raise Problem('VALIDATION','Duplicate query filters are not accepted.')
        return dict(pairs)
    def authenticate(login,password):
        with settings.connect() as conn:
            identity(conn,settings)
            row=conn.execute('SELECT * FROM workflow.demo_users WHERE login_name=%s',(login,)).fetchone()
        valid=check_password(password,row['password_hash'] if row else dummy)
        if not valid or not row or not row['active']:raise Problem('AUTH_REQUIRED','Demo login or password is incorrect.',401)
        return row

    @app.exception_handler(Problem)
    async def problem(request,exc):
        if request.url.path.startswith('/api/'):
            return JSONResponse(dict(code=exc.code,message=exc.message,fields=exc.fields,request_id=getattr(request.state,'request_id','')),status_code=exc.status)
        if exc.code=='AUTH_REQUIRED' and request.method=='GET':return RedirectResponse('/login',status_code=303)
        return templates.TemplateResponse(request=request,name='error.html',context=context(request,error=exc,actor=None),status_code=exc.status)

    @app.exception_handler(Exception)
    async def unexpected(request,exc):
        # Do not echo exception strings, SQL, supplied passwords or session tokens.
        problem=Problem('INTERNAL_ERROR','The request could not be completed. Use the request reference with the local maintainer.',500)
        return await app.exception_handlers[Problem](request,problem)

    @app.get('/')
    def home():return RedirectResponse('/queue',status_code=303)

    @app.get('/login',response_class=HTMLResponse)
    def login(request:Request):
        s=session(request)
        if not s:s=sessions.create()
        response=templates.TemplateResponse(request=request,name='login.html',context=dict(request=request,session=s,actor=None,environment_id=settings.environment_id))
        return attach(response,s)

    @app.post('/login')
    async def do_login(request:Request):
        s=session(request);form=await request.form()
        if set(form)!= {'csrf','login','password'} or len(list(form.multi_items()))!=3:raise Problem('VALIDATION','Login requires exactly the three displayed fields.')
        sessions.csrf(s,form.get('csrf'));login=str(form['login']);password=str(form['password'])
        if len(login)>64 or len(password)>256:raise Problem('VALIDATION','Login fields are too long.')
        sessions.throttle(login);user=await run_in_threadpool(authenticate,login,password)
        return attach(RedirectResponse('/queue',status_code=303),sessions.rotate(s,user['user_id']))

    @app.post('/logout')
    async def logout(request:Request):
        s=session(request,True);form=await request.form();sessions.csrf(s,form.get('csrf'));sessions.remove(s.token)
        response=RedirectResponse('/login',status_code=303);response.delete_cookie(COOKIE,path='/');return response

    @app.get('/queue',response_class=HTMLResponse)
    def queue(request:Request):
        user=who(request);data=queries.queue(settings,user['user_id'],params(request))
        base={**data['filters'],'page_size':str(data['page_size'])}
        data.update(previous='/queue?'+urlencode({**base,'page':data['page']-1}) if data['page']>1 else None,
            next='/queue?'+urlencode({**base,'page':data['page']+1}) if data['page']*data['page_size']<data['count'] else None,
            export_url='/export.csv?'+urlencode(base),create_fields=fields_for('CREATE',data),operation_id=str(uuid4()),create_token=str(uuid4()))
        return render(request,'queue.html',**data)

    @app.get('/cases/{case_id}',response_class=HTMLResponse)
    def case(request:Request,case_id:str):
        user=who(request);data=queries.detail(settings,user['user_id'],case_id)
        data['forms']=[dict(action=a,fields=fields_for(a,data),operation_id=str(uuid4())) for a in data['actions']]
        return render(request,'case.html',**data)

    @app.get('/evidence',response_class=HTMLResponse)
    def evidence(request:Request):return render(request,'evidence.html',actor=who(request))

    @app.get('/evidence/documents/{name}')
    def evidence_document(request:Request,name:str):
        who(request)
        documents={'specification.pdf':ROOT/'output/pdf/Chicago 311 Detailed Requirements and Acceptance Plan - 2026-12-05.pdf',
                   'readiness.txt':ROOT/'docs/S07 Readiness Review - 2026-12-05.txt'}
        if name not in documents:raise Problem('CASE_NOT_FOUND','Evidence document not available.',404)
        return FileResponse(documents[name],filename=documents[name].name)

    @app.get('/api/cases')
    def queue_api(request:Request):
        user=who(request);return queries.queue(settings,user['user_id'],params(request))

    @app.get('/api/cases/{case_id}')
    def case_api(request:Request,case_id:str):
        user=who(request);return queries.detail(settings,user['user_id'],case_id)

    @app.post('/api/commands')
    async def submit(request:Request):
        s=session(request,True);sessions.csrf(s,request.headers.get('x-csrf-token'))
        if request.headers.get('content-type','').split(';')[0]!='application/json':raise Problem('VALIDATION','Use a JSON command with the displayed form.')
        try:
            def pairs(items):
                if len(dict(items))!=len(items):raise ValueError('Duplicate JSON keys')
                return dict(items)
            raw=json.loads(await request.body(),object_pairs_hook=pairs,parse_constant=lambda v: (_ for _ in ()).throw(ValueError()))
        except (ValueError,UnicodeError):raise Problem('VALIDATION','The command is not valid JSON.')
        status,result,replayed=await run_in_threadpool(workflow.submit,s.actor_id,raw)
        return JSONResponse(result,status_code=status,headers={'X-Demo-Replayed':'true' if replayed else 'false'})

    @app.get('/export.csv')
    def export(request:Request):
        user=who(request);data=queries.queue(settings,user['user_id'],params(request),export=True)
        return Response(queries.export_csv(data),media_type='text/csv',headers={
            'Content-Disposition':'attachment; filename="Chicago311-Synthetic-Queue.csv"',
            'X-Demo-Environment':settings.environment_id,'X-Demo-Export-UTC':datetime.now(timezone.utc).isoformat(),
            'X-Demo-Filters':json.dumps(data['filters'],sort_keys=True),'X-Demo-Row-Count':str(data['count'])})

    return app


def main():
    import uvicorn
    with exclusive_local_run():uvicorn.run(create_app(),host='127.0.0.1',port=8552,log_level='warning',access_log=False)


if __name__=='__main__':main()
