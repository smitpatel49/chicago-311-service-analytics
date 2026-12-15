"""Author a separate PBIP for synthetic case/event/episode reporting."""
import argparse
import json
import re
from pathlib import Path
import uuid

from service_operations import powerbi_build as B
from workflow_demo.reporting import ROOT, VERSION, digest, write

def column_type(table,column):
    ints={'blocked','current_episode','version','audit_exception','event_seq','episode','operation_matches','clock_order_valid','state_change','block_change','duration_eligible'}
    nums={'open_age_hours','elapsed_hours'}
    if table=='Provenance':return 'string','type text'
    return ('int64','Int64.Type') if column in ints else ('double','type number') if column in nums else ('string','type text')

def measures():
    output=[]
    def add(name, expression, fmt='#,0'):
        output.append(dict(name=name,expression=expression,formatString=fmt,displayFolder='Synthetic only'))
    def count(name,table,condition=None):
        add(name,f'COALESCE(COUNTROWS({table}),0)' if not condition else f'CALCULATE(COALESCE(COUNTROWS({table}),0),KEEPFILTERS({condition}))')
    count('Cases','Cases')
    for outcome in ['Completed','Canceled','Nonterminal']:count(outcome+' Cases','Cases',f'Cases[outcome] == "{outcome}"')
    count('Blocked Cases','Cases','Cases[blocked] == 1')
    count('Unassigned Cases','Cases','Cases[current_owner] == "Unassigned"')
    count('Unclassified Cases','Cases','Cases[category] == "Unclassified"')
    add('Median Open Age Hours','MEDIAN(Cases[open_age_hours])','0.0000')
    add('P90 Open Age Hours','PERCENTILEX.INC(FILTER(Cases,NOT ISBLANK(Cases[open_age_hours])),Cases[open_age_hours],0.9)','0.0000')
    count('Episodes','Episodes')
    for outcome in ['Completed','Canceled','Nonterminal']:count(outcome+' Episodes','Episodes',f'Episodes[outcome] == "{outcome}"')
    for outcome in ['Completed','Canceled']:
        add('Median '+outcome+' Episode Hours',f'CALCULATE(MEDIAN(Episodes[elapsed_hours]),KEEPFILTERS(Episodes[outcome] == "{outcome}"),KEEPFILTERS(Episodes[duration_eligible] == 1))','0.00000000')
    count('Events','Events')
    for name,col in [('State Changes','state_change'),('Block Changes','block_change'),('Matched Operations','operation_matches')]:
        add(name,f'COALESCE(SUM(Events[{col}]),0)')
    for name,condition in [('Reopens','Events[action] IN {"REOPEN","REOPEN_CANCELED"}'),
                           ('Verification Failures','Events[action] == "VERIFY_FAIL"'),
                           ('Verification Attempts','Events[action] IN {"VERIFY_PASS","VERIFY_FAIL"}'),
                           ('Reassignments','Events[action] == "REASSIGN"'),
                           ('Unmatched Events','Events[operation_matches] == 0'),
                           ('Clock Order Exceptions','Events[clock_order_valid] == 0')]:count(name,'Events',condition)
    count('Audit Exception Cases','Cases','Cases[audit_exception] == 1')
    add('Verification Failure Rate','DIVIDE([Verification Failures],[Verification Attempts])','0.0%')
    add('Blocked Share','DIVIDE([Blocked Cases],[Cases])','0.0%')
    # CASES is reserved in DAX; always quote model table identifiers.
    for item in output:
        item['expression']=re.sub(r'\b(Cases|Events|Episodes)(?=\[|[),])',r"'\1'",item['expression'])
    return output

class Page(B.Page):
    def __init__(self,index,name,title,subtitle):
        self.name=f'p{index:02d}';self.display=name;self.visuals=[];self.counter=0
        self.text(24,10,1232,20,f'SYNTHETIC WORKFLOW DEMONSTRATION  /  {index:02d} OF 04',10,'#16796F',True)
        self.text(24,34,1232,46,title,26,'#15334B',True)
        self.text(24,83,1232,26,subtitle,11,'#536679')
        for i,(column,title) in enumerate([('state','Current state'),('category','Current category'),('priority','Current priority'),('current_owner','Current owner')]):
            self.slicer(24+i*311,117,299,66,B.c('Cases',column),title,'Workflow_'+column)
    def footer(self,text):self.text(24,680,1232,100,text,11)

def pages(label):
    result=[]
    p=Page(1,'Current queue','Current synthetic queue',label)
    p.cards(['Cases','Completed Cases','Canceled Cases','Nonterminal Cases','Blocked Cases'])
    p.chart(24,326,470,304,B.c('Cases','state'),'Cases','Current state | cases, not events')
    p.table(510,326,746,210,[B.c('Cases','category'),B.m('Cases'),B.m('Unassigned Cases'),B.m('Unclassified Cases')],'Current classification | unclassified is explicit')
    p.card(510,554,365,108,'Median Open Age Hours')
    p.card(891,554,365,108,'P90 Open Age Hours')
    p.footer('Synthetic prototype records only; no City operations or resident data. Current ownership is not historical ownership.\nShared filters select current case attributes on every page. Nonterminal age uses the fixed UTC observation, not live NOW().\nElapsed and blocked intervals do not measure staff touch time, effort, savings or capacity.')
    result.append(p)
    p=Page(2,'Events & rework','Events, ownership and rework','Sequence orders history; UTC event filters are local to this page')
    p.cards(['Events','State Changes','Reopens','Verification Failures','Matched Operations'])
    for x,w,col,title in [(24,390,'action','Event action'),(430,390,'event_day','Event day (UTC)'),(836,420,'owner_after','Owner after event')]:
        p.slicer(x,320,w,66,B.c('Events',col),title)
    p.table(24,400,600,250,[B.c('Events','action'),B.m('Events'),B.m('State Changes'),B.m('Block Changes')],'Commands and actual state changes')
    p.table(640,400,616,250,[B.c('Events','role'),B.m('Events'),B.m('Reassignments')],'Event-time role | not current owner')
    p.footer('CREATE is an intake event, excluded from State Changes. Same-state assignment/block commands remain events.\nHistorical event owner comes from immutable before/after snapshots; missing differs from Unassigned.\nRetries are not additional events. Persisted operation matches do not measure rejected requests or retry frequency.')
    result.append(p)
    p=Page(3,'Episodes & outcomes','Episodes and separate outcomes','Each CREATE or explicit renewal begins an episode; a case may have more than one')
    p.cards(['Episodes','Completed Episodes','Canceled Episodes','Nonterminal Episodes'])
    p.slicer(24,320,390,66,B.c('Episodes','outcome'),'Historical episode outcome')
    p.card(430,320,402,90,'Median Completed Episode Hours')
    p.card(848,320,408,90,'Median Canceled Episode Hours')
    p.table(24,432,1232,218,[B.c('Episodes','outcome'),B.m('Episodes'),B.m('Median Completed Episode Hours'),B.m('Median Canceled Episode Hours')],'Separate completed and canceled episode durations | UTC hours')
    p.footer('Episode outcomes are historical terminal boundaries, not current case outcomes. Reopen preserves the earlier outcome.\nVERIFY_FAIL is rework in the same episode; REOPEN and REOPEN_CANCELED start a new episode.\nMissing or nonmonotone timestamps suppress durations. Completed and canceled medians remain separate; empty populations stay blank.')
    result.append(p)
    p=Page(4,'Audit & provenance','Audit completeness and observation','No joins to City source metrics; no normal workflow mutation')
    p.cards(['Cases','Events','Matched Operations','Unmatched Events','Audit Exception Cases'])
    p.table(24,326,1232,136,[B.c('Provenance','label'),B.c('Provenance','as_of_utc'),B.c('Provenance','verification')],'Snapshot provenance | read this before interpreting results')
    p.table(24,482,1232,168,[B.c('Cases','state'),B.m('Cases'),B.m('Audit Exception Cases')],'One case row | event and episode facts cannot fan out case counts')
    p.footer('Audit matches compare event, operation, case and actor identifiers. No credentials, free-text reasons or canonical intents imported.\nThis report has its own immutable local files/model. Existing analytical reports and their four original warnings stay separate.\nSynthetic tests and technical reporting acceptance do not establish business UAT, City approval or achieved benefits.')
    result.append(p)
    # Reuse only pure visual helpers; replace their historical measure host.
    def replace(value):
        if isinstance(value,dict):return {k:replace(v) for k,v in value.items()}
        if isinstance(value,list):return [replace(v) for v in value]
        return value.replace('CaseSnapshot','Cases') if isinstance(value,str) else value
    for p in result:
        p.visuals=replace(p.visuals)
        for v in p.visuals:
            if v['visual']['visualType'] in ['clusteredColumnChart','clusteredBarChart']:
                v['visual']['objects']['labels'][0]['properties'].update(labelDisplayUnits=B.num(1),labelPrecision=B.num(0))
    return result

def build(snapshot,project):
    snapshot=Path(snapshot).resolve();project=Path(project).resolve()
    if not project.is_relative_to(ROOT/'bi') or project.exists():raise ValueError('Choose a NEW bi directory')
    manifest=json.loads((snapshot/'manifest.json').read_text())
    if manifest['format']!=VERSION or not (snapshot/'READY').exists():raise ValueError('Unverified synthetic snapshot')
    tables=[]
    for name,item in manifest['files'].items():
        path=snapshot/item['file']
        if digest(path)!=item['sha256']:raise ValueError('Snapshot hash mismatch')
        columns=[];types=[]
        for col in item['columns']:
            dtype,mtype=column_type(name,col)
            columns.append(dict(name=col,dataType=dtype,sourceColumn=col,summarizeBy='none',
                                lineageTag=str(uuid.uuid5(uuid.NAMESPACE_URL,'wa08/'+name+'/'+col))))
            types.append('{"'+col+'",'+mtype+'}')
        expression=['let',f' Source=Csv.Document(File.Contents("{path.as_posix()}"),[Delimiter=",",Encoding=65001,QuoteStyle=QuoteStyle.Csv]),',
                    ' Headers=Table.PromoteHeaders(Source,[PromoteAllScalars=true]),',
                    ' Nulls=Table.ReplaceValue(Headers,"",null,Replacer.ReplaceValue,Table.ColumnNames(Headers)),',
                    ' Typed=Table.TransformColumnTypes(Nulls,{'+','.join(types)+'},"en-US")','in Typed']
        table=dict(name=name,columns=columns,partitions=[dict(name=name,mode='import',source=dict(type='m',expression=expression))])
        if name=='Cases':table['measures']=measures()
        tables.append(table)
    model=dict(compatibilityLevel=1606,model=dict(culture='en-US',sourceQueryCulture='en-US',defaultPowerBIDataSourceVersion='powerBI_V3',
        dataAccessOptions=dict(legacyRedirects=True,returnErrorValuesAsNull=False),annotations=[dict(name='__PBI_TimeIntelligenceEnabled',value='0')],
        tables=tables,relationships=[dict(name=table+'_Cases',fromTable=table,fromColumn='case_id',toTable='Cases',toColumn='case_id',crossFilteringBehavior='oneDirection') for table in ['Events','Episodes']]))
    project.mkdir(parents=True)
    write(project/'Workflow.SemanticModel/model.bim',model)
    write(project/'Workflow.SemanticModel/definition.pbism',dict(version='4.2',settings={}))
    report=project/'Workflow.Report'
    write(report/'definition.pbir',dict(version='4.0',datasetReference=dict(byPath=dict(path='../Workflow.SemanticModel'))))
    write(report/'definition/version.json',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json','version':'2.0.0'})
    write(report/'definition/report.json',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.3.0/schema.json',
         'themeCollection':{'baseTheme':{'name':'CY24SU10','reportVersionAtImport':{'visual':'2.15.0','report':'3.4.0','page':'2.3.1'},'type':'SharedResources'}},
         'resourcePackages':[{'name':'SharedResources','type':'SharedResources','items':[{'name':'CY24SU10','path':'BaseThemes/CY24SU10.json','type':'BaseTheme'}]}],
         'settings':{'useEnhancedTooltips':False}})
    report_pages=pages('Fixed observation: '+manifest['as_of_utc']+' | SYNTHETIC ONLY')
    for p in report_pages:p.save(report)
    write(report/'definition/pages/pages.json',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json',
         'pageOrder':[p.name for p in report_pages],'activePageName':'p01'})
    entry=project/'Chicago 311 Synthetic Workflow - 2026-12-13.pbip'
    write(entry,dict(version='1.0',artifacts=[dict(report=dict(path='Workflow.Report'))],settings=dict(enableAutoRecovery=True)))
    write(project/'build-manifest.json',dict(source_snapshot_manifest_sha256=digest(snapshot/'manifest.json'),tables=4,relationships=2,measures=len(measures()),pages=4,synthetic_only=True))
    return entry

def dax_query(case):
    clauses=[]
    for key,value in case.items():
        table='Cases' if key in {'state','category','priority','current_owner','blocked'} else 'Events' if key in {'action','event_day','owner_after'} else 'Episodes' if key=='outcome' else None
        if table:
            literal=str(value) if isinstance(value,int) else '"'+value.replace('"','""')+'"'
            clauses.append(f"TREATAS({{{literal}}},'{table}'[{key}])")
    row='ROW('+','.join('"'+m['name']+'",['+m['name']+']' for m in measures())+')'
    return 'EVALUATE '+('CALCULATETABLE('+row+','+','.join(clauses)+')' if clauses else row)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--snapshot',required=True);p.add_argument('--out',required=True)
    a=p.parse_args();print(build(a.snapshot,a.out))
