/* Keep the original intent across uncertain network outcomes, even after navigation. */
'use strict';
(() => {
  const meta = name => document.querySelector(`meta[name="${name}"]`)?.content || '';
  const env=meta('environment-id'), actor=meta('actor-id');
  if (!actor) return;
  const key=`chicago311.pending.${env}.${actor}`;
  const panel=document.querySelector('#pending'), errors=document.querySelector('#errors');
  let busy=false;
  const load=()=> {try{return JSON.parse(sessionStorage.getItem(key)||'null');}catch{return null;}};
  function refreshPending(){
    const pending=load();panel.hidden=!pending;
    if(pending)document.querySelector('#pending-summary').textContent=`${pending.action} · ${pending.case_id||'New original synthetic case'} · Original expected version ${pending.expected_version}`;
    for(const button of document.querySelectorAll('form.command button'))button.disabled=busy||!!pending;
    document.querySelector('#retry-pending').disabled=busy;
    document.querySelector('#discard-pending').disabled=busy;
  }
  function showError(data,form){
    errors.hidden=false;document.querySelector('#error-message').textContent=`${data.code||'NETWORK_UNCERTAIN'}: ${data.message}`;
    document.querySelector('#error-reference').textContent=data.request_id?`Request reference: ${data.request_id}`:'';
    if(form)for(const [name,message] of Object.entries(data.fields||{})){
      const names=name==='duplicate_review'?['duplicate_disposition','parent_case_id','unlinked_reason']:[name];
      for(const fieldName of names){
        const input=form.elements.namedItem(fieldName);if(!input)continue;
        input.setAttribute('aria-invalid','true');const error=document.getElementById(`error-${form.dataset.action}-${fieldName}`);
        if(error){error.textContent=message;input.setAttribute('aria-describedby',error.id);}
      }
    }
    errors.focus();
  }
  async function send(raw,form){
    busy=true;refreshPending();errors.hidden=true;
    try{
      const response=await fetch('/api/commands',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':meta('csrf-token')},body:JSON.stringify(raw),credentials:'same-origin'});
      const data=await response.json();
      if(response.ok){sessionStorage.removeItem(key);location.assign(`/cases/${encodeURIComponent(data.case_id)}`);return;}
      if(response.status>=500||response.status===401){
        showError({...data,message:data.message+' The original submission is retained. Sign in again as the same persona if needed, then retry unchanged.'},form);
      }else{
        sessionStorage.removeItem(key);showError(data,form);
        // Definitive rejection: review fresh state before making a NEW command, never guess a version.
        if(['STALE_VERSION','OPERATION_CONFLICT','CREATE_TOKEN_CONFLICT','CASE_NOT_FOUND','TRANSITION_NOT_ALLOWED'].includes(data.code)){
          for(const f of document.querySelectorAll('form.command'))f.dataset.needsReview='true';
        }else if(form){form.dataset.operation=crypto.randomUUID();}
      }
    }catch{
      showError({message:'The response is uncertain. Retry the original submission; it will not create a second event if already saved.'},form);
    }finally{
      busy=false;refreshPending();
      for(const f of document.querySelectorAll('form.command'))if(f.dataset.needsReview==='true')f.querySelector('button').disabled=true;
    }
  }
  document.querySelector('#retry-pending').addEventListener('click',()=>{const p=load();if(p&&!busy)send(p,null);});
  document.querySelector('#discard-pending').addEventListener('click',()=>{sessionStorage.removeItem(key);location.reload();});
  for(const form of document.querySelectorAll('form.command'))form.addEventListener('submit',event=>{
    event.preventDefault();if(busy||load())return;
    for(const input of form.querySelectorAll('[aria-invalid]')){input.removeAttribute('aria-invalid');input.removeAttribute('aria-describedby');}
    for(const error of form.querySelectorAll('.field-error'))error.textContent='';
    const values=Object.fromEntries(new FormData(form));const action=form.dataset.action;const reason=values.reason;delete values.reason;
    for(const name of ['parent_case_id','unlinked_reason'])if(name in values&&values[name]==='')values[name]=null;
    if(action==='SET_BLOCK')values.blocked=values.blocked==='true';
    if(action==='REOPEN_CANCELED'){
      values.duplicate_review=form.dataset.disposition==='UNREVIEWED'?{duplicate_disposition:values.duplicate_disposition,parent_case_id:values.parent_case_id,unlinked_reason:values.unlinked_reason}:null;
      delete values.duplicate_disposition;delete values.parent_case_id;delete values.unlinked_reason;
    }
    const raw={environment_id:env,operation_id:form.dataset.operation,action,expected_version:Number(form.dataset.version),reason,payload:values};
    if(action==='CREATE')raw.create_token=form.dataset.createToken;else raw.case_id=form.dataset.case;
    try{sessionStorage.setItem(key,JSON.stringify(raw));}catch{showError({message:'Browser session storage is unavailable. Enable it before submitting so an uncertain response can be retried safely.'},form);return;}
    send(raw,form);
  });
  refreshPending();
})();
