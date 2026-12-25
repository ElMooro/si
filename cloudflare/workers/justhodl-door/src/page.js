// The sign-in page and its script. It is the site's own landing page (jh-landing.css / jh-landing.js, unchanged) with the
// door's part added: a sign-in held in this browser is shown to the door, and the door's cookie comes back.
export const PAGE = `<!DOCTYPE html>
<html lang="en" class="jh-landing-on">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="robots" content="noindex,nofollow">
<meta name="theme-color" content="#000000">
<title>justhodl.ai</title>
<script src="/_door/door.js"></script>
<link rel="stylesheet" href="/jh-landing.css">
<style>
html,body{background:#000;margin:0;min-height:100%}
#jd{display:flex;flex-direction:column;gap:10px;width:min(340px,86vw);margin:14px auto 0}
#jd[hidden]{display:none}
.jd-app #jl-ways,.jd-app #jl-new,.jd-app #jl-personal{display:none!important}
.jd-note{color:#a89a6a;font-size:13px;line-height:1.5;text-align:center;margin:0}
</style>
<script src="/auth-config.js"></script>
<script src="/jh-landing.js"></script>
</head>
<body></body>
</html>
`;

export const DOOR_JS = `(function(){
"use strict";
var KEEP="jh-door-back",NEWPW="jh-landing-new-password",KEY=/^sb-[a-z0-9]+-auth-token$/;
function g(id){return document.getElementById(id)}
// Khalid 2026-12-25: no sign-in in the Windows app. There this page only says how the computer is allowed (link.js); the code by e-mail is in the app's own small window.
var APP=null;try{var w=window.jhDesktop||(window.top!==window&&window.top.jhDesktop);if(w&&typeof w.link==="function")APP=w}catch(e){}
if(APP)document.documentElement.classList.add("jd-app");
function say(t,bad){var s=g("jl-say");if(s){s.textContent=t||"";s.className="jl-say"+(bad?" bad":"")}}
function read(){
 try{for(var i=0;i<localStorage.length;i++){var k=localStorage.key(i);if(!KEY.test(k))continue;
  var v=JSON.parse(localStorage.getItem(k)||"null"),s=v&&(v.currentSession||v);
  if(s&&s.access_token)return{key:k,s:s}}}catch(e){}
 return null}
function here(){return location.pathname+location.search}
var arriving=/(^|[#&?])(access_token|error_description|code)=/.test(location.hash+location.search);
try{if(!arriving&&location.pathname!=="/_door/"&&(location.pathname!=="/"||!sessionStorage.getItem(KEEP)))sessionStorage.setItem(KEEP,here()+location.hash)}catch(e){}
function back(){var b="/";try{b=sessionStorage.getItem(KEEP)||"/";sessionStorage.removeItem(KEEP)}catch(e){}
 if(!/^\\/(?![\\/\\\\])/.test(b))b="/";
 if(b===here()+location.hash)location.reload();else location.replace(b)}
function post(path,body){return fetch(path,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body||{}),credentials:"same-origin",cache:"no-store"})
 .then(function(r){return r.json().catch(function(){return{}}).then(function(j){return{ok:r.ok,status:r.status,body:j}})})
 .catch(function(){return{ok:false,status:0,body:{}}})}
function fresh(h){
 var c=window.JUSTHODL_AUTH_CONFIG||{};
 if(!h.s.refresh_token||(h.s.expires_at||0)*1000>Date.now()+60000)return Promise.resolve(h.s);
 return fetch(c.supabaseUrl+"/auth/v1/token?grant_type=refresh_token",{method:"POST",headers:{apikey:c.supabaseAnonKey,"Content-Type":"application/json"},body:JSON.stringify({refresh_token:h.s.refresh_token})})
  .then(function(r){return r.ok?r.json():null}).then(function(j){if(j&&j.access_token){if(!j.expires_at)j.expires_at=Math.floor(Date.now()/1000)+(j.expires_in||3600);try{localStorage.setItem(h.key,JSON.stringify(j))}catch(e){}return j}return h.s})
  .catch(function(){return h.s})}
var busy=false,last="";
function show(){
 try{if(sessionStorage.getItem(NEWPW)==="1")return}catch(e){}
 var h=read();if(!h||busy||h.s.access_token===last)return;
 busy=true;say("Opening\\u2026");
 fresh(h).then(function(s){last=s.access_token;return post("/_door/session",{access_token:s.access_token})}).then(function(r){
  busy=false;
  if(r.ok)return back();
  if(r.status===403){try{localStorage.removeItem(h.key)}catch(e){}return say("That account can't open this site. It is a personal website for one person.",true)}
  if(r.status===401){try{localStorage.removeItem(h.key)}catch(e){}if(APP){APP.noSession&&APP.noSession();return}return say("That sign-in has run out. Sign in again.",true)}
  if(APP)return setTimeout(function(){last=""},20000);
  say("The sign-in service did not answer. Use a code by e-mail below.",true)})}
function codes(){
 var ways=g("jl-ways");if(!ways||g("jd"))return;
 var d=document.createElement("div");d.id="jd";
 if(APP){d.innerHTML='<p class="jd-note"><b>Allow this computer once.</b><br>Open JustHodl on your phone and tap Allow. Everything opens here by itself after that.</p><button class="jl-btn" type="button" id="jd-show">Show the number</button>';
  ways.parentNode.insertBefore(d,ways.nextSibling);g("jd-show").addEventListener("click",function(){APP.link()});return}
 d.innerHTML='<button class="jl-btn" type="button" id="jd-send">E-mail me a code</button>'
  +'<form id="jd-form" hidden novalidate style="display:none;flex-direction:column;gap:10px"><label class="jl-sr" for="jd-code">Code</label>'
  +'<input class="jl-in" id="jd-code" autocomplete="one-time-code" autocapitalize="characters" spellcheck="false" maxlength="12" placeholder="Code from the e-mail">'
  +'<button class="jl-btn jl-go" type="submit">Open with the code</button></form>'
  +'<p class="jd-note">The code goes to the owner of this site. It works even when Google or the password sign-in is down.</p>';
 ways.parentNode.insertBefore(d,ways.nextSibling);
 var id="";
 g("jd-send").addEventListener("click",function(){var b=this;b.disabled=true;say("Sending\\u2026");
  post("/_door/code/send").then(function(r){b.disabled=false;
   if(!r.ok)return say(r.status===429?"Several codes were sent just now. Use the newest one, or wait an hour.":"The e-mail could not be sent. Use another way in.",true);
   id=r.body.id;var f=g("jd-form");f.hidden=false;f.style.display="flex";say("The code is on its way. It works for 15 minutes.");g("jd-code").focus()})});
 g("jd-form").addEventListener("submit",function(e){e.preventDefault();var c=g("jd-code").value.replace(/[^A-Za-z0-9]/g,"").toUpperCase();
  if(!c)return say("Type the code from the e-mail.",true);say("Opening\\u2026");
  post("/_door/code/check",{id:id,code:c}).then(function(r){if(r.ok)return back();say("That code is not right or has run out. Send a new one.",true)})})}
function tick(){codes();show()}
document.addEventListener("DOMContentLoaded",function(){tick();setInterval(tick,700)});
})();
`;
