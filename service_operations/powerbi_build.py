"""Generate the five-page PBIP and an import model from a verified SQL snapshot."""
import argparse
import copy
import json
from pathlib import Path
import uuid

from service_operations.database import ROOT
from service_operations.smoke import sha256,write_json

RENAMES={
 'Date':{'day_label':'Creation day'},'ServiceType':{'sr_type':'Service type'},
 'Snapshot':{'snapshot_label':'Observed snapshot'},
 'Outcome':{'outcome_display':'Administrative outcome'},
 'DemoPolicy':{'scenario_label':'Illustrative policy'},
 'CaseSnapshot':{'open_age_band':'Open age band'},
 'Warnings':{'sr_number':'Request ID','status':'Source status','warning_code':'Warning',
             'closed_date':'Closed (source local)','last_modified_date':'Modified (source local)'}
}
INTS={'row_index','operational_flag','warning_count','age_band_order','source_rows','staged_rows',
      'rejected_rows','raw_rows','duplicate_true','duplicate_false','duplicate_unknown',
      'duplicate_invalid_type','outcome_order','scenario_order'}
BOOLS={'duplicate','legacy_record','timing_eligible','demo_threshold_eligible','demo_threshold_breached','has_warning'}
NUMS={'elapsed_days','target_days'}
DATES={'created_date','last_modified_date','closed_date','calendar_date'}


def measures():
    result=[]
    def add(name,expression,fmt='#,0',folder='Counts'):
        result.append(dict(name=name,expression=expression,formatString=fmt,displayFolder=folder))
    add('Raw Source Rows','COALESCE(SUM(RunAudit[source_rows]),0)')
    add('Source Rejected Rows','COALESCE(SUM(RunAudit[rejected_rows]),0)')
    add('Staged Cohort Rows','COALESCE(COUNTROWS(CaseSnapshot),0)')
    add('Operational Requests','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[operational_flag] == 1))')
    add('Excluded Requests','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[operational_flag] == 0))')
    add('Unknown Operational Inputs','COALESCE(COUNTROWS(FILTER(CaseSnapshot,ISBLANK(CaseSnapshot[operational_flag]))),0)')
    add('Timing Eligible Requests','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[timing_eligible] == TRUE()))')
    add('Invalid Staged Rows','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[analytic_state] == "invalid"))')
    add('Selected Cohort Open','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[analytic_state] == "open"))')
    add('Administrative Closed','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[analytic_state] == "closed"))')
    add('Warning Rows','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[has_warning] == TRUE()))',folder='Quality')
    add('Warning Entries','COALESCE(SUM(CaseSnapshot[warning_count]),0)',folder='Quality')
    add('Open Warning Rows','CALCULATE([Warning Rows],KEEPFILTERS(CaseSnapshot[analytic_state] == "open"))',folder='Quality')
    add('Source Duplicate Rows','COALESCE(SUM(RawProfile[duplicate_true]),0)',folder='Quality')
    add('Missing Community Area','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[community_area_key] == "Unknown"))',folder='Quality')
    add('Raw Denominator Scope Supported','IF(ISFILTERED(CaseSnapshot)||ISFILTERED(Outcome)||ISFILTERED(Warnings),0,1)',folder='Quality')
    add('Quality Exception Share','IF([Raw Denominator Scope Supported]=1,DIVIDE([Source Rejected Rows]+[Invalid Staged Rows],[Raw Source Rows]),BLANK())','0.0%',folder='Quality')
    add('Source Duplicate Share','IF([Raw Denominator Scope Supported]=1,DIVIDE([Source Duplicate Rows],[Raw Source Rows]),BLANK())','0.0%',folder='Quality')
    add('Configured Threshold Eligible','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[demo_threshold_eligible] == TRUE()))',folder='Stored policy')
    add('Configured Breach Rows','CALCULATE([Staged Cohort Rows],KEEPFILTERS(CaseSnapshot[demo_threshold_breached] == TRUE()))',folder='Stored policy')
    add('Configured Breach Rate','DIVIDE([Configured Breach Rows],[Configured Threshold Eligible])','0.0%',folder='Stored policy')
    add('Timing Rows Without Target','COALESCE(COUNTROWS(FILTER(CaseSnapshot,CaseSnapshot[timing_eligible] == TRUE() && ISBLANK(CaseSnapshot[target_days]))),0)',folder='Stored policy')
    for kind,key in [('Completed','administrative_completed'),('Canceled','administrative_canceled')]:
        restriction=f'KEEPFILTERS(Outcome[outcome_label] == "{key}")'
        add(f'{kind} Closed',f'CALCULATE([Administrative Closed],{restriction})')
        add(f'Median {kind} Days',f'IF([{kind} Closed]=0,BLANK(),CALCULATE(MEDIAN(CaseSnapshot[elapsed_days]),KEEPFILTERS(CaseSnapshot[analytic_state] == "closed"),{restriction}))','0.00',folder='Nominal days')
        add(f'P90 {kind} Days',f'IF([{kind} Closed]=0,BLANK(),CALCULATE(PERCENTILEX.INC(CaseSnapshot,CaseSnapshot[elapsed_days],0.9),KEEPFILTERS(CaseSnapshot[analytic_state] == "closed"),{restriction}))','0.00',folder='Nominal days')
    add('Median Open Age Days','IF([Selected Cohort Open]=0,BLANK(),CALCULATE(MEDIAN(CaseSnapshot[elapsed_days]),KEEPFILTERS(CaseSnapshot[analytic_state] == "open")))','0.00',folder='Nominal days')
    add('P90 Open Age Days','IF([Selected Cohort Open]=0,BLANK(),CALCULATE(PERCENTILEX.INC(CaseSnapshot,CaseSnapshot[elapsed_days],0.9),KEEPFILTERS(CaseSnapshot[analytic_state] == "open")))','0.00',folder='Nominal days')
    add('Median Closed by Outcome','IF(HASONEVALUE(Outcome[outcome_label]) && [Administrative Closed]>0,CALCULATE(MEDIAN(CaseSnapshot[elapsed_days]),KEEPFILTERS(CaseSnapshot[analytic_state] == "closed")),BLANK())','0.00',folder='Nominal days')
    add('P90 Closed by Outcome','IF(HASONEVALUE(Outcome[outcome_label]) && [Administrative Closed]>0,CALCULATE(PERCENTILEX.INC(CaseSnapshot,CaseSnapshot[elapsed_days],0.9),KEEPFILTERS(CaseSnapshot[analytic_state] == "closed")),BLANK())','0.00',folder='Nominal days')
    add('Scenario Target Days','SELECTEDVALUE(DemoPolicy[target_days])','0',folder='Demonstration only')
    add('Scenario Target Label','IF(ISBLANK([Scenario Target Days]),"No target selected",FORMAT([Scenario Target Days],"0") & " nominal calendar days")','',folder='Demonstration only')
    add('Scenario Eligible','IF(ISBLANK([Scenario Target Days]),0,[Timing Eligible Requests])',folder='Demonstration only')
    add('Scenario Breaches','VAR t=[Scenario Target Days] RETURN IF(ISBLANK(t),BLANK(),COALESCE(COUNTROWS(FILTER(CaseSnapshot,CaseSnapshot[timing_eligible] == TRUE() && CaseSnapshot[elapsed_days]>t)),0))',folder='Demonstration only')
    add('Scenario Breach Rate','IF(HASONEVALUE(Outcome[outcome_label]),DIVIDE([Scenario Breaches],[Scenario Eligible]),BLANK())','0.0%',folder='Demonstration only')
    for prefix,restriction in [('Open','KEEPFILTERS(Outcome[outcome_label] == "open")'),
                               ('Completed','KEEPFILTERS(Outcome[outcome_label] == "administrative_completed")'),
                               ('Canceled','KEEPFILTERS(Outcome[outcome_label] == "administrative_canceled")')]:
        for metric in ['Eligible','Breaches','Breach Rate']:
            add(f'{prefix} Scenario {metric}',f'CALCULATE([Scenario {metric}],{restriction})','0.0%' if metric=='Breach Rate' else '#,0',folder='Demonstration only')
    return result


def column_type(name):
    return ('int64','Int64.Type') if name in INTS else ('boolean','type logical') if name in BOOLS else (
        ('double','type number') if name in NUMS else ('dateTime','type date' if name=='calendar_date' else 'type datetime') if name in DATES else ('string','type text'))


def build_model(snapshot):
    manifest=json.loads((snapshot/'manifest.json').read_text(encoding='utf-8'))
    tables=[]
    for name,item in manifest['files'].items():
        path=snapshot/item['file']
        if sha256(path)!=item['sha256']:raise ValueError('Import snapshot hash mismatch')
        columns=[];mtypes=[]
        for source in item['columns']:
            data_type,mtype=column_type(source);alias=RENAMES.get(name,{}).get(source,source)
            if name=='Warnings' and source in {'closed_date','last_modified_date'}:
                data_type,mtype='string','type text'  # Preserve seconds/subseconds in warning evidence.
            col={'name':alias,'dataType':data_type,'sourceColumn':source,'summarizeBy':'none',
                 'lineageTag':str(uuid.uuid5(uuid.NAMESPACE_URL,f'chicago311/{name}/{source}'))}
            if data_type=='dateTime':col['formatString']='yyyy-MM-dd' if source=='calendar_date' else 'yyyy-MM-dd HH:mm'
            if source=='calendar_date':col['annotations']=[{'name':'UnderlyingDateTimeDataType','value':'Date'}]
            if name=='CaseSnapshot':col['isHidden']=source!='open_age_band'
            elif name=='Warnings':col['isHidden']=source not in RENAMES['Warnings']
            elif name in RENAMES:col['isHidden']=source not in RENAMES[name]
            if source=='open_age_band':col['sortByColumn']='age_band_order'
            if source=='day_label':col['sortByColumn']='calendar_date'
            if source=='outcome_display':col['sortByColumn']='outcome_order'
            if source=='scenario_label':col['sortByColumn']='scenario_order'
            columns.append(col);mtypes.append('{"'+source+'", '+mtype+'}')
        expression=['let',f'  Source = Csv.Document(File.Contents("{path.as_posix()}"),[Delimiter=",",Encoding=65001,QuoteStyle=QuoteStyle.Csv]),',
          '  Headers = Table.PromoteHeaders(Source,[PromoteAllScalars=true]),',
          '  Nulls = Table.ReplaceValue(Headers,"",null,Replacer.ReplaceValue,Table.ColumnNames(Headers)),',
          '  Typed = Table.TransformColumnTypes(Nulls,{'+', '.join(mtypes)+'},"en-US")','in Typed']
        table={'name':name,'columns':columns,'partitions':[{'name':name,'mode':'import','source':{'type':'m','expression':expression}}],
               'annotations':[{'name':'PBI_ResultType','value':'Table'}]}
        if name in {'RunAudit','RawProfile'}:table['isHidden']=True
        if name=='CaseSnapshot':table['measures']=measures()
        tables.append(table)
    relationships=[]
    for fact in ['CaseSnapshot','RunAudit','RawProfile','Warnings']:
        for dimension,from_col,to_col in [('Date','created_day_key','created_day_key'),('ServiceType','sr_type','Service type'),('Snapshot','snapshot_id','snapshot_id')]:
            relationships.append({'name':f'{fact}_{dimension}','fromTable':fact,'fromColumn':from_col,
                                  'toTable':dimension,'toColumn':to_col,'crossFilteringBehavior':'oneDirection'})
        if fact in {'CaseSnapshot','Warnings'}:
            relationships.append({'name':f'{fact}_Outcome','fromTable':fact,'fromColumn':'outcome_label',
                                  'toTable':'Outcome','toColumn':'outcome_label','crossFilteringBehavior':'oneDirection'})
    return {'compatibilityLevel':1606,'model':{'culture':'en-US','sourceQueryCulture':'en-US',
       'defaultPowerBIDataSourceVersion':'powerBI_V3','dataAccessOptions':{'legacyRedirects':True,'returnErrorValuesAsNull':False},
       'annotations':[{'name':'__PBI_TimeIntelligenceEnabled','value':'0'}],
       'tables':tables,'relationships':relationships}}


def lit(value):
    return {'expr':{'Literal':{'Value':value}}}
def num(value):return lit(str(value)+'D')
def color(value):return {'solid':{'color':lit("'"+value+"'")}}
def field(table,name,measure=False):
    return {'Measure' if measure else 'Column':{'Expression':{'SourceRef':{'Entity':table}},'Property':name}}
def projection(table,name,measure=False):
    return {'field':field(table,name,measure),'queryRef':table+'.'+name,'nativeQueryRef':name,'active':True}
def m(name):return ('CaseSnapshot',name,True)
def c(table,name):return (table,name,False)


def categorical_filter(visual,table,column,values):
    visual['filterConfig']={'filters':[{'name':'Scope_'+visual['name'],'type':'Categorical',
       'field':field(table,column),'filter':{'Version':2,'From':[{'Name':'s','Entity':table,'Type':0}],
       'Where':[{'Condition':{'In':{'Expressions':[{'Column':{'Expression':{'SourceRef':{'Source':'s'}},'Property':column}}],
          'Values':[[{'Literal':{'Value':"'"+value.replace("'","''")+"'"}}] for value in values]}}}]}}]}


class Page:
    def __init__(self,index,name,title,subtitle):
        self.name=f'p{index:02d}';self.display=name;self.visuals=[];self.counter=0
        self.text(24,10,1232,20,f'CHICAGO 311  /  INDEPENDENT CASE STUDY  /  {index:02d} OF 05',10,'#16796F',True)
        self.text(24,34,1232,46,title,26,'#15334B',True)
        self.text(24,83,1232,26,subtitle,11,'#536679')
        self.slicer(24,117,260,66,c('Date','Creation day'),'Creation day','DateSync')
        self.slicer(296,117,504,66,c('ServiceType','Service type'),'Service type','TypeSync')
        self.slicer(812,117,444,66,c('Snapshot','Observed snapshot'),'Observed snapshot','SnapshotSync',True)
    def base(self,x,y,w,h,kind):
        self.counter+=1
        v={'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.9.0/schema.json',
           'name':f'{self.name}v{self.counter:02d}','position':{'x':x,'y':y,'width':w,'height':h,'z':self.counter*1000,'tabOrder':self.counter*1000},
           'visual':{'visualType':kind}}
        self.visuals.append(v);return v
    def panel(self,v,title=None):
        objects={'background':[{'properties':{'show':lit('true'),'color':color('#FFFFFF'),'transparency':num(0)}}],
            'border':[{'properties':{'show':lit('true'),'color':color('#DFE7EB'),'radius':num(7)}}],
            'padding':[{'properties':{side:num(12) for side in ['top','bottom','left','right']}}]}
        if title:objects['title']=[{'properties':{'show':lit('true'),'text':lit("'"+title.replace("'","''")+"'"),'fontColor':color('#15334B'),'fontSize':num(12)}}]
        v['visual']['visualContainerObjects']=objects
    def text(self,x,y,w,h,text,size=12,shade='#15334B',bold=False):
        v=self.base(x,y,w,h,'textbox')
        v['visual']['visualContainerObjects']={'padding':[{'properties':{side:num(0) for side in ['top','bottom','left','right']}}],
            'background':[{'properties':{'show':lit('false'),'transparency':num(100)}}]}
        v['visual']['objects']={'general':[{'properties':{'paragraphs':[{'textRuns':[{'value':line,
          'textStyle':{'fontFamily':'Segoe UI','fontSize':f'{size}pt','fontWeight':'bold' if bold else 'normal','color':shade}}]} for line in text.split('\n')]}}]}
        return v
    def card(self,x,y,w,h,name):
        v=self.base(x,y,w,h,'cardVisual');self.panel(v)
        v['visual']['query']={'queryState':{'Data':{'projections':[projection(*m(name))]}}}
        aliases={'Timing Eligible Requests':'Timing eligible','Staged Cohort Rows':'Staged rows',
                 'Quality Exception Share':'Exception share','Source Rejected Rows':'Rejected rows',
                 'Open Scenario Eligible':'Open eligible','Completed Scenario Eligible':'Completed eligible',
                 'Canceled Scenario Eligible':'Canceled eligible','Open Scenario Breach Rate':'Open > target (%)',
                 'Completed Scenario Breach Rate':'Completed > target (%)',
                 'Canceled Scenario Breach Rate':'Canceled > target (%)','Scenario Target Label':'Illustrative target'}
        if name in aliases:v['visual']['query']['queryState']['Data']['projections'][0]['displayName']=aliases[name]
        v['visual']['objects']={'value':[{'properties':{'fontSize':num(27),'labelDisplayUnits':num(1)},'selector':{'id':'default'}}],
           'label':[{'properties':{'fontSize':num(10)},'selector':{'id':'default'}}],
           'layout':[{'properties':{'paddingUniform':num(0)},'selector':{'id':'default'}}]}
        if name=='Scenario Target Label':v['visual']['objects']['value'][0]['properties']['fontSize']=num(20)
        return v
    def cards(self,names,y=202,h=102):
        w=(1232-12*(len(names)-1))/len(names)
        for i,name in enumerate(names):self.card(24+i*(w+12),y,w,h,name)
    def slicer(self,x,y,w,h,source,title,sync=None,single=False):
        v=self.base(x,y,w,h,'slicer');self.panel(v)
        v['visual']['query']={'queryState':{'Values':{'projections':[projection(*source)]}}}
        v['visual']['objects']={'data':[{'properties':{'mode':lit("'Dropdown'")}}],
           'header':[{'properties':{'show':lit('true'),'text':lit("'"+title+"'"),'textSize':num(11)}}],
           'selection':[{'properties':{'singleSelect':lit('true' if single else 'false'),'selectAllCheckboxEnabled':lit('false')}}]}
        if sync:v['visual']['syncGroup']={'groupName':sync,'fieldChanges':True,'filterChanges':True}
        return v
    def table(self,x,y,w,h,fields,title):
        v=self.base(x,y,w,h,'tableEx');self.panel(v,title)
        v['visual']['query']={'queryState':{'Values':{'projections':[projection(*f) for f in fields]}}}
        v['visual']['objects']={'columnHeaders':[{'properties':{'autoSizeColumnWidth':lit('true'),'fontSize':num(10)}}],
                               'values':[{'properties':{'fontSize':num(11)}}],
                               'totals':[{'properties':{'show':lit('false')}}]}
        return v
    def chart(self,x,y,w,h,category,metric,title):
        v=self.base(x,y,w,h,'clusteredColumnChart');self.panel(v,title)
        v['visual']['query']={'queryState':{'Category':{'projections':[projection(*category)]},'Y':{'projections':[projection(*m(metric))]}}}
        v['visual']['objects']={'categoryAxis':[{'properties':{'fontSize':num(10)}}],
           'valueAxis':[{'properties':{'fontSize':num(10)}}],'labels':[{'properties':{'show':lit('true'),'fontSize':num(11)}}],
           'dataPoint':[{'properties':{'defaultColor':color('#16796F')}}]}
        return v
    def save(self,root):
        folder=root/'definition/pages'/self.name
        for v in self.visuals:write_json_mkdir(folder/'visuals'/v['name']/'visual.json',v)
        interactions=[]
        for source in self.visuals:
            if source['visual']['visualType'] in {'tableEx','clusteredColumnChart','clusteredBarChart'}:
                for target in self.visuals:
                    if target['name']!=source['name']:interactions.append({'source':source['name'],'target':target['name'],'type':'NoFilter'})
        page={'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json',
          'name':self.name,'displayName':self.display,'displayOption':'FitToPage','width':1280,'height':800,
          'objects':{'background':[{'properties':{'color':color('#F1F5F7'),'transparency':num(0)}}]},'visualInteractions':interactions}
        write_json_mkdir(folder/'page.json',page)


def write_json_mkdir(path,value):
    path.parent.mkdir(parents=True,exist_ok=True);write_json(path,value)


def pages():
    result=[]
    p=Page(1,'Demand & eligibility','Demand and analytical eligibility','One-day creation cohort: 15 Jan 2025 | Latest state observed 28 Nov 2026, 04:04 Chicago')
    p.cards(['Raw Source Rows','Staged Cohort Rows','Operational Requests','Timing Eligible Requests','Warning Rows'])
    v=p.chart(24,326,490,304,c('CaseSnapshot','status'),'Staged Cohort Rows','Source statuses | all staged requests')
    v['visual']['visualType']='clusteredBarChart'
    v['visual']['query']['queryState']['Category']['projections'][0]['displayName']='Source status'
    p.table(530,326,726,304,[c('Outcome','Administrative outcome'),m('Staged Cohort Rows'),m('Operational Requests'),m('Timing Eligible Requests')],'Counts first | outcomes kept separate')
    p.text(24,653,1232,114,'Six source-marked duplicates remain in raw/staged counts and are excluded from timing.\nAdministrative completion or cancellation does not verify work performed. Four warnings remain visible.\nThis convenience sample is one creation day and one service type; it is not full January demand or City backlog.',12)
    result.append(p)
    p=Page(2,'Open cohort aging','Selected cohort open aging','Ages use the fixed observation clock | Nominal calendar days, including weekends and holidays')
    p.cards(['Selected Cohort Open','Median Open Age Days','P90 Open Age Days','Open Warning Rows'])
    v=p.chart(24,326,600,310,c('CaseSnapshot','Open age band'),'Selected Cohort Open','Descriptive age bands | eligible open only')
    categorical_filter(v,'CaseSnapshot','analytic_state',['open'])
    p.table(640,326,616,310,[c('ServiceType','Service type'),m('Selected Cohort Open'),m('Median Open Age Days'),m('P90 Open Age Days')],'Open counts and age | sample cohort')
    p.text(24,658,1232,108,'Open requests remain visible alongside closed records. These are observed open cases from the selected creation cohort.\nThey are not the City\'s total backlog or a reconstruction of past statuses. Age bands are descriptive, not SLAs.\nSource timestamps stay floating; exact physical elapsed hours across daylight-saving changes are not claimed.',12)
    result.append(p)
    p=Page(3,'Administrative closure','Administrative closure, separate outcomes','Completed and canceled remain separate | Durations measure recorded intervals, not staff handling time')
    p.cards(['Completed Closed','Median Completed Days','Canceled Closed','Median Canceled Days','Warning Rows'])
    p.text(24,322,760,44,'Use the outcome selector to inspect either administrative outcome.',12)
    p.slicer(830,318,426,64,c('Outcome','Administrative outcome'),'Administrative outcome',single=False)
    v=p.table(24,398,1232,242,[c('Outcome','Administrative outcome'),m('Administrative Closed'),m('Median Closed by Outcome'),m('P90 Closed by Outcome'),m('Warning Rows')],'Nominal calendar days | separate eligible populations')
    categorical_filter(v,'Outcome','outcome_label',['administrative_completed','administrative_canceled'])
    p.text(24,662,1232,110,'Completed statistics exclude source-marked duplicates. Canceled records never count as completed service.\nClosed statistics omit still-open requests; inspect the open-aging page alongside this page.\nModification-before-closure warnings are retained; the source cause is unknown. P90 uses continuous interpolation.',12)
    result.append(p)
    p=Page(4,'Demo policy scenarios','Demonstration policy scenarios','Illustrative arithmetic only | No official City SLA or stored target has been configured')
    p.slicer(24,202,390,90,c('DemoPolicy','Illustrative policy'),'Illustrative policy',single=True)
    p.card(430,202,826,90,'Scenario Target Label')
    p.cards(['Open Scenario Eligible','Completed Scenario Eligible','Canceled Scenario Eligible','Open Scenario Breach Rate','Completed Scenario Breach Rate','Canceled Scenario Breach Rate'],y=314,h=110)
    p.table(24,446,1232,198,[c('Outcome','Administrative outcome'),m('Scenario Eligible'),m('Scenario Breaches'),m('Scenario Breach Rate')],'What-if comparison | outcome populations stay separate')
    p.text(24,664,1232,106,'Unconfigured means unknown breach results. Selecting a demonstration changes only report calculations, not source records.\nBreach means nominal elapsed days greater than the selected illustration; equality is within that illustration.\nThese comparisons do not predict savings, service improvements or causal effects.',12)
    result.append(p)
    p=Page(5,'Quality & provenance','Quality, warnings and provenance','Warnings are distinct from invalidity | Four source timestamp warnings remain available for inspection')
    p.cards(['Raw Source Rows','Source Rejected Rows','Invalid Staged Rows','Warning Rows','Quality Exception Share'])
    p.table(24,327,1232,242,[c('Warnings','Request ID'),c('Warnings','Source status'),c('Warnings','Closed (source local)'),c('Warnings','Modified (source local)'),c('Warnings','Warning')],'Preserved source warnings | floating timestamps')
    p.text(24,590,1232,188,'A 0% project-defined exception share does not mean the source is free of issues. Four nonblocking warnings remain.\nSource: City of Chicago Data Portal, 311 Service Requests (v6vf-nfxy). Creation cohort: 15 Jan 2025 only.\nOriginal extraction: 28 Nov 2026, 10:04:14-10:04:20 UTC. Analytical observation: 04:04:20 Chicago civil time.\nThe report imports a verified SQL snapshot; refresh the export before refreshing Power BI. No City engagement is claimed.\nRaw-denominator percentages support shared observation/day/type filters only. Case-only filters suppress those percentages.',12)
    result.append(p)
    return result


def build(snapshot,project):
    snapshot=Path(snapshot).resolve();project=Path(project).resolve()
    if not project.is_relative_to(ROOT/'bi') or project.exists():raise ValueError('Choose a new project folder inside bi')
    model=build_model(snapshot);project.mkdir(parents=True)
    write_json_mkdir(project/'Chicago311.SemanticModel/model.bim',model)
    write_json_mkdir(project/'Chicago311.SemanticModel/definition.pbism',{'version':'4.2','settings':{}})
    write_json_mkdir(project/'Chicago311.Report/definition.pbir',{'version':'4.0','datasetReference':{'byPath':{'path':'../Chicago311.SemanticModel'}}})
    write_json_mkdir(project/'Chicago311.Report/definition/version.json',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json','version':'2.0.0'})
    write_json_mkdir(project/'Chicago311.Report/definition/report.json',{
       '$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.3.0/schema.json',
       'themeCollection':{'baseTheme':{'name':'CY24SU10','reportVersionAtImport':{'visual':'2.15.0','report':'3.4.0','page':'2.3.1'},'type':'SharedResources'}},
       'resourcePackages':[{'name':'SharedResources','type':'SharedResources','items':[{'name':'CY24SU10','path':'BaseThemes/CY24SU10.json','type':'BaseTheme'}]}],
       'settings':{'useEnhancedTooltips':False}})
    report_pages=pages()
    for p in report_pages:p.save(project/'Chicago311.Report')
    write_json_mkdir(project/'Chicago311.Report/definition/pages/pages.json',{
       '$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.0.0/schema.json',
       'pageOrder':[p.name for p in report_pages],'activePageName':'p01'})
    entry=project/'Chicago 311 Service Operations - 2026-11-28.pbip'
    write_json(entry,{'version':'1.0','artifacts':[{'report':{'path':'Chicago311.Report'}}],'settings':{'enableAutoRecovery':True}})
    write_json(project/'build-manifest.json',{'source_snapshot_manifest_sha256':sha256(snapshot/'manifest.json'),
       'snapshot_directory':str(snapshot),'tables':len(model['model']['tables']),'measures':len(measures()),
       'relationships':len(model['model']['relationships']),'pages':5,'visuals':sum(len(p.visuals) for p in report_pages),
       'source_mode':'Verified local SQL snapshot; no database credentials in report'})
    print(json.dumps({'project':str(entry),'tables':len(model['model']['tables']),'measures':len(measures()),'pages':5},indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--snapshot',required=True);parser.add_argument('--out',required=True)
    a=parser.parse_args();build(a.snapshot,a.out)
