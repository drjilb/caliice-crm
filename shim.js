// Cali~Ice · conexión con Supabase (base de datos, sesión y tiempo real)
(()=>{
const SB_URL='https://vfgcejjuophapesjzhpj.supabase.co',SB_KEY='sb_publishable_UKIXP1-u3Hl-uHrr9FTe1Q_wU4P4jdA';
const sb=window.supabase.createClient(SB_URL,SB_KEY,{auth:{persistSession:true,autoRefreshToken:true,detectSessionInUrl:true}});
const CALI=window.CALI={diag:{},sb,uid:null,email:'',rol:'',activo:false,lector:false,puede:false,perfiles:[],onPerfiles:null};
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const perm=e=>{const x=new Error(e&&e.message||'sin permiso');x.code='invalid_argument';return x};
const chk=(r)=>{if(r.error){if(r.error.code==='42501'||/row-level security/i.test(r.error.message||''))throw perm(r.error);throw r.error}return r.data};
const rid=()=>{const a='abcdefghijklmnopqrstuvwxyz0123456789';let s='';const b=crypto.getRandomValues(new Uint8Array(20));for(const x of b)s+=a[x%36];return s};

// ---------- caché local + tiempo real ----------
const CACHE={},SUBS=[];let chan=null;
const emit=col=>SUBS.filter(s=>s.col===col).forEach(s=>{try{s.fire()}catch(e){console.error(e)}});
function ensureChan(){if(chan)return;chan=sb.channel('docs-rt').on('postgres_changes',{event:'*',schema:'public',table:'docs'},p=>{
  const r=(p.new&&p.new.col)?p.new:p.old;if(!r||!CACHE[r.col])return;
  if(p.eventType==='DELETE')CACHE[r.col].delete(r.id);else CACHE[r.col].set(r.id,r.data);emit(r.col)}).subscribe()}
const loading={};
function loadCol(col){if(loading[col])return loading[col];CALI.diag[col]='cargando';return loading[col]=(async()=>{const m=new Map();let from=0;try{
  for(;;){const d=chk(await sb.from('docs').select('id,data').eq('col',col).order('id').range(from,from+999));d.forEach(r=>m.set(r.id,r.data));if(d.length<1000)break;from+=1000}
  }catch(e){CALI.diag[col]='error: '+(e&&(e.message||e.code)||e);delete loading[col];throw e}
  CACHE[col]=m;CALI.diag[col]='ok ('+m.size+')';return m})()}
const where=path=>{const p=String(path).split('/');return p[0]==='portal'?{col:'portal',id:p[1],owner:p[1]}:{col:p[0],id:p[1]}};

// si la sesión expiró (computadora dormida, pestaña abierta muchas horas) se renueva y se reintenta una vez
async function ret(fn){try{return await fn()}catch(e){if(e&&e.code==='invalid_argument'){const r=await sb.auth.refreshSession();if(r.error||!r.data?.session){alert('Tu sesión expiró. Vuelve a entrar con tu correo.');await sb.auth.signOut();location.reload();throw e}return await fn()}throw e}}
function docRef(col,id,owner){return{
  id,
  set(data){return ret(async()=>{const row={col,id,data};if(owner)row.owner=owner;const d=chk(await sb.from('docs').upsert(row,{onConflict:'col,id'}).select('id'));if(!d||!d.length)throw perm();CACHE[col]?.set(id,data);emit(col)})},
  update(patch){return ret(async()=>{let cur=CACHE[col]?.get(id);if(!cur){const d=chk(await sb.from('docs').select('data').eq('col',col).eq('id',id));if(!d.length)throw Object.assign(new Error('no existe'),{code:'not_found'});cur=d[0].data}
    const nx={...cur};for(const [k,v] of Object.entries(patch)){if(v&&typeof v==='object'&&v.__delete__===true)delete nx[k];else nx[k]=v}
    const d=chk(await sb.from('docs').update({data:nx}).eq('col',col).eq('id',id).select('id'));if(!d.length)throw perm();CACHE[col]?.set(id,nx);emit(col)})},
  delete(){return ret(async()=>{chk(await sb.from('docs').delete().eq('col',col).eq('id',id));CACHE[col]?.delete(id);emit(col)})},
  onSnapshot(cb,err){const s={col,fire:()=>{const d=CACHE[col]?.get(id);cb({exists:!!d,data:()=>d,metadata:{fromCache:false}})}};ensureChan();SUBS.push(s);
    loadCol(col).then(()=>s.fire(),e=>err&&err(e));return()=>SUBS.splice(SUBS.indexOf(s),1)}
}}
const db={
  collection(col){return{
    doc:id=>docRef(col,id),
    async add(data){const id=rid();await docRef(col,id).set(data);return{id}},
    onSnapshot(cb,err){const s={col,fire:()=>cb({docs:[...(CACHE[col]||new Map()).entries()].map(([id,d])=>({id,data:()=>d})),metadata:{fromCache:false}})};ensureChan();SUBS.push(s);
      loadCol(col).then(()=>s.fire(),e=>err&&err(e));return()=>SUBS.splice(SUBS.indexOf(s),1)}
  }},
  doc(path){const w=where(path);return docRef(w.col,w.id,w.owner)}
};

// ---------- solicitudes de acceso (sustituye a la "presencia") ----------
const room={
  async presence(p){if(!p||p.vincular==null){await sb.from('solicitudes').delete().eq('user_id',CALI.uid);return}
    chk(await sb.from('solicitudes').upsert({user_id:CALI.uid,email:CALI.email,codigo:String(p.vincular).slice(0,40)}))},
  onPeers(cb){const load=async()=>{const r=await sb.from('solicitudes').select('*');cb({peers:(r.data||[]).map(x=>({peer:x.user_id,by:x.user_id,isMe:x.user_id===CALI.uid,presence:{vincular:x.codigo},email:x.email}))})};
    load();sb.channel('sol-rt').on('postgres_changes',{event:'*',schema:'public',table:'solicitudes'},load).subscribe()}
};
const user={
  canEdit:async()=>CALI.lector,
  id:async()=>CALI.uid,
  async profiles(ids){const r=await sb.from('perfiles').select('user_id,email').in('user_id',ids);const o={};(r.data||[]).forEach(x=>o[x.user_id]={name:x.email});return o}
};
const downloads={async save({filename,data}){const u=URL.createObjectURL(data);const a=document.createElement('a');a.href=u;a.download=filename;document.body.appendChild(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(u),4000)}};

// ---------- accesos (solo dueño) ----------
async function loadPerfiles(){if(!CALI.lector)return;const r=await sb.from('perfiles').select('*').order('creado');CALI.perfiles=r.data||[];CALI.onPerfiles&&CALI.onPerfiles()}
document.addEventListener('change',async e=>{const t=e.target;if(!t.dataset||!t.dataset.acc)return;const id=t.dataset.uid;
  const patch=t.dataset.acc==='rol'?{rol:t.value,editor_activo:false}:{editor_activo:t.checked};
  const r=await sb.from('perfiles').update(patch).eq('user_id',id).select('user_id');
  if(r.error||!r.data?.length)alert('No se pudo cambiar el acceso');loadPerfiles()});

// ---------- inicio de sesión ----------
const READY=(async()=>{
  const {data:{session}}=await sb.auth.getSession();
  if(!session){showLogin();return new Promise(()=>{})}
  CALI.uid=session.user.id;CALI.email=(session.user.email||'').toLowerCase();
  let pr=null;for(let i=0;i<5&&!pr;i++){const r=await sb.from('perfiles').select('*').eq('user_id',CALI.uid).maybeSingle();pr=r.data;if(!pr)await new Promise(r=>setTimeout(r,800))}
  CALI.rol=pr?.rol||'pendiente';CALI.activo=!!pr?.editor_activo;
  CALI.lector=['dueno','editor'].includes(CALI.rol);CALI.puede=CALI.rol==='dueno'||(CALI.rol==='editor'&&CALI.activo);
  sessionBar();
  if(CALI.lector){loadPerfiles();sb.channel('perf-rt').on('postgres_changes',{event:'*',schema:'public',table:'perfiles'},async p=>{
    if(p.new&&p.new.user_id===CALI.uid&&p.new.editor_activo!==CALI.activo){location.reload();return}loadPerfiles()}).subscribe()}
  return true})();

function sessionBar(){const f=document.createElement('p');f.className='note';f.style.cssText='max-width:1080px;margin:10px auto 0;text-align:center;font-size:13px';
  f.innerHTML=`Sesión: ${esc(CALI.email)}${CALI.rol==='editor'&&!CALI.activo?' · <b>solo lectura</b> (José Ignacio debe activar tu permiso de edición)':''} · <button type="button" class="btn" id="cpass" style="min-height:32px;padding:0 10px;font-size:13px">Crear contraseña</button> <button type="button" class="btn" id="salir" style="min-height:32px;padding:0 10px;font-size:13px">Salir</button>`;
  document.querySelector('main').appendChild(f);f.querySelector('#cpass').onclick=cambiarPass;f.querySelector('#salir').onclick=async()=>{await sb.auth.signOut();location.reload()}}

function showLogin(){
  const st=document.getElementById('status');if(st)st.hidden=true;
  const v=document.getElementById('view');
  v.innerHTML=`<div class="card" style="max-width:460px;margin:30px auto"><h2>Entrar a Cali~Ice</h2>
  <form id="lg"><label class="f">Correo<input id="lgM" type="email" autocomplete="username" required></label>
  <label class="f">Contraseña<input id="lgP" type="password" autocomplete="current-password" required minlength="6"></label>
  <button class="btn p" style="width:100%;margin-top:12px">Entrar</button></form><p id="lgS" class="note" hidden></p>
  <details style="margin-top:12px"><summary style="cursor:pointer;font-weight:700">¿Primera vez o no tienes contraseña?</summary>
  <p style="margin:8px 0 0;font-size:15px">Te mandamos un link al correo para entrar. Ya adentro, crea tu contraseña en "Crear contraseña" (abajo de la página) y la próxima vez entras directo.</p>
  <button type="button" class="btn" id="lgL" style="width:100%;margin-top:10px">Mandarme el link al correo</button></details></div>`;
  const msg=(t,w)=>{const s=document.getElementById('lgS');s.hidden=false;s.classList.toggle('w',!!w);s.textContent=t};
  document.getElementById('lg').onsubmit=async e=>{e.preventDefault();const b=e.target.querySelector('button');b.disabled=true;
    const {error}=await sb.auth.signInWithPassword({email:document.getElementById('lgM').value.trim(),password:document.getElementById('lgP').value});
    b.disabled=false;if(error){msg(/invalid/i.test(error.message)?'Correo o contraseña incorrectos. Si nunca has creado contraseña, usa "Mandarme el link al correo".':'No se pudo entrar: '+error.message,true);return}location.reload()};
  document.getElementById('lgL').onclick=async()=>{const m=document.getElementById('lgM').value.trim();if(!m){msg('Escribe tu correo arriba.',true);return}const b=document.getElementById('lgL');b.disabled=true;
    const {error}=await sb.auth.signInWithOtp({email:m,options:{emailRedirectTo:location.origin+location.pathname}});b.disabled=false;
    msg(error?(/rate|limit|seconds|429/i.test(error.message+error.status)?'El sistema de correos solo permite mandar pocos links por hora. Entra con tu contraseña, o espera hasta una hora y vuelve a intentar.':'No se pudo mandar el link: '+error.message):`Listo. Revisa ${m} (y la carpeta de spam) y abre el link desde este mismo dispositivo.`,!!error)}}

function cambiarPass(){const o=document.createElement('div');o.style.cssText='position:fixed;inset:0;z-index:9999;background:#0008;display:grid;place-items:center;padding:16px';
  o.innerHTML=`<form class="card" role="dialog" aria-modal="true" style="max-width:380px;width:100%;margin:0"><h3>Crear o cambiar contraseña</h3><input type="email" autocomplete="username" value="${esc(CALI.email)}" hidden>
  <label class="f">Nueva contraseña (mínimo 8)<input id="np1" type="password" autocomplete="new-password" minlength="8" required></label><label class="f">Repítela<input id="np2" type="password" autocomplete="new-password" minlength="8" required></label>
  <p id="npS" class="note w" hidden></p><div class="row" style="margin-top:12px"><button class="btn p grow">Guardar</button><button type="button" class="btn" id="npX">Cancelar</button></div></form>`;
  document.body.appendChild(o);const f=o.querySelector('form'),e1=o.querySelector('#np1'),s=o.querySelector('#npS');setTimeout(()=>e1.focus(),30);
  o.querySelector('#npX').onclick=()=>o.remove();
  f.onsubmit=async ev=>{ev.preventDefault();const a=e1.value,b=o.querySelector('#np2').value;if(a.length<8||a!==b){s.hidden=false;s.textContent=a!==b?'Las contraseñas no coinciden.':'Usa al menos 8 caracteres.';return}
    const {error}=await sb.auth.updateUser({password:a});if(error){s.hidden=false;s.textContent='No se pudo guardar: '+error.message;return}o.remove();alert('Contraseña guardada. La próxima vez entra con tu correo y contraseña.')}}

document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible')sb.auth.getSession().then(r=>{const ex=r.data?.session?.expires_at;if(ex&&ex*1000-Date.now()<120000)sb.auth.refreshSession()})});
const API={user,db,room,downloads};
window.claude={use:n=>READY.then(()=>API[n]||Promise.reject(new Error('no disponible')))};
})();
