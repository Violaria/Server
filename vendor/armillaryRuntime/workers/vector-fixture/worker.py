#!/usr/bin/env python3
"""Deterministic protocol fixture, not an embedding model or a production backend."""
import json
import os
from pathlib import Path
import sys
import time

capability=json.loads((Path(__file__).parent/'capability.json').read_text())
def reply(key,result):
 print(json.dumps({'protocolVersion':'1.0','id':key,'result':result}),flush=True)
for line in sys.stdin:
 request=json.loads(line);key=request['id'];method=request['method']
 if method=='hello':reply(key,{'protocolVersion':'1.0'})
 elif method=='describe':reply(key,{'capabilities':[capability]})
 elif method=='cancel':reply(key,{'cancelled':True})
 elif method=='invoke':
  data=request['params']['input'];mode=data.get('mode','normal')
  if mode=='slow':time.sleep(30)
  if mode=='oversize':print('x'*1048577,flush=True);continue
  if mode=='crash':sys.exit(7)
  if mode=='invalid':reply(key,{'vector':'wrong'});continue
  if mode=='progress':print(json.dumps({'protocolVersion':'1.0','id':key,'method':'event','params':{'progress':0.5}}),flush=True)
  text=data['text'];reply(key,{'vector':[len(text),sum(map(ord,text))%997,len(set(text))],
   'sessionId':request['params']['context']['sessionId'],
   'credentialInherited':any(name not in {'PATH','LANG'} for name in os.environ)})
