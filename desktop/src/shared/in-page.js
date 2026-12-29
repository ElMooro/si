'use strict';
// Runs one of the reading scripts in a page of YouTube and asks it how far it is. The script goes in as itself, the way an app puts its own code in a
// page: YouTube's pages turn text into code for nobody (Trusted Types), so an eval() there ends in an error. That kept every playlist and channel
// unread on Dec 28, 2026, and every video on the phone, while the stand-in pages of the tests allowed it. They forbid it now too.
// when: what must be true of the page first · name: what the script leaves on window · first: run once after it · each: run before every look
// -> what look() says, as text; '' while the page is not there; {"stage":"fault","why"} when the script could not run
module.exports = ({ when, name, script, first = '', each = '' }) => `(function(){try{if(!(${when}))return '';${each}
if(!window.${name}){${script}
${first}}return window.${name}.look();}catch(e){return JSON.stringify({stage:'fault',why:'The app could not read this page: '+String(e&&e.message||e).slice(0,160)});}})()`;
