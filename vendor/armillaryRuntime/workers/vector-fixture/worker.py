#!/usr/bin/env python3
"""Deterministic protocol fixture, not an embedding model or a production backend."""
import json
import os
from pathlib import Path
import sys
import time

capability=json.loads((Path(__file__).parent/'capability.json').read_text())
def reply(key,result):
 print(json.dumps({'ProtocolVersion':'1.0','Id':key,'Result':result}),flush=True)
for line in sys.stdin:
 request=json.loads(line);key=request['Id'];method=request['Method']
 if method=='Hello':reply(key,{'ProtocolVersion':'1.0'})
 elif method=='Describe':reply(key,{'Capabilities':[capability]})
 elif method=='Cancel':reply(key,{'Cancelled':True})
 elif method=='Invoke':
  data=request['Params']['Input'];mode=data.get('Mode','Normal')
  if mode=='Slow':time.sleep(30)
  if mode=='Oversize':print('x'*1048577,flush=True);continue
  if mode=='Crash':sys.exit(7)
  if mode=='Invalid':reply(key,{'Vector':'wrong'});continue
  if mode=='Progress':print(json.dumps({'ProtocolVersion':'1.0','Id':key,'Method':'Event','Params':{'Progress':0.5}}),flush=True)
  text=data['Text'];reply(key,{'Vector':[len(text),sum(map(ord,text))%997,len(set(text))],
   'SessionId':request['Params']['Context']['SessionId'],
   'CredentialInherited':any(name not in {'PATH','LANG'} for name in os.environ)})
