-- Synthetic fixtures, never use these credentials in production.
INSERT INTO locations VALUES ('demo','Asia/Hebron',sha256(convert_to('demo-enrollment','UTF8'))),('demo-2','UTC',sha256(convert_to('demo-enrollment','UTF8')));
INSERT INTO employees VALUES ('100','demo'),('101','demo'),('100','demo-2');
