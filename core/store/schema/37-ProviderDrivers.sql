-- One driver per provider: instances that named an implementation name its
-- driver, and bindings name no driver.
UPDATE Configs SET Body = json_set(Body, '$.Driver', CASE json_extract(Body, '$.Driver')
    WHEN 'Gemini-Images' THEN 'Gemini'
    WHEN 'Gemini-Speech' THEN 'Gemini'
    WHEN 'Gemini-Transcribe' THEN 'Gemini'
    WHEN 'Gemini-Video' THEN 'Gemini'
    WHEN 'OpenAI-Images' THEN 'OpenAI'
    WHEN 'OpenAI-Speech' THEN 'OpenAI'
    WHEN 'OpenAI-Transcribe' THEN 'OpenAI'
    WHEN 'Seed-Images' THEN 'Seed'
    WHEN 'Seed-Video' THEN 'Seed'
    WHEN 'ComfyUI-Video' THEN 'ComfyUI'
    WHEN 'Ollama-Embeddings' THEN 'Ollama'
    WHEN 'vLLM-Vision' THEN 'vLLM'
  END)
WHERE Kind = 'Instances' AND json_extract(Body, '$.Driver') IN (
  'Gemini-Images', 'Gemini-Speech', 'Gemini-Transcribe', 'Gemini-Video',
  'OpenAI-Images', 'OpenAI-Speech', 'OpenAI-Transcribe', 'Seed-Images',
  'Seed-Video', 'ComfyUI-Video', 'Ollama-Embeddings', 'vLLM-Vision');
-- A conversation driver states its context meter; the parameter sorts first.
UPDATE Configs SET Body = json_set(Body, '$.Parameters',
    json_patch(json_object('ContextMeter', 'Utf8Estimate'), json_extract(Body, '$.Parameters')))
WHERE Kind = 'Instances'
  AND json_extract(Body, '$.Driver') IN ('Gemini', 'OpenAI', 'Seed', 'Ollama', 'vLLM')
  AND json_type(Body, '$.Parameters.ContextMeter') IS NULL;
UPDATE Configs SET Body = json_remove(Body, '$.Driver')
WHERE Kind IN ('Bindings', 'CapabilityBindings') AND json_type(Body, '$.Driver') IS NOT NULL;
