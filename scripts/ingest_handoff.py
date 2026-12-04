"""Submit an explicit file through the same durable intake and TAM path as HTTP."""
import argparse
import json
from pathlib import Path
from uuid import uuid4

from lumen_core.intake import IntakeStore
from lumen_core.pipeline import LocalPipeline


def main():
    root=Path(__file__).resolve().parents[1]
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('file',type=Path)
    parser.add_argument('--batch-id',default=None)
    parser.add_argument('--actor',default='user@example.invalid')
    parser.add_argument('--database',type=Path,default=root/'data/lumen_core.db')
    args=parser.parse_args()
    intake=IntakeStore(args.database.resolve().parent/'ingress')
    batch_id=args.batch_id or str(uuid4())
    intake.submit(batch_id,args.file.read_bytes(),args.actor)
    print(json.dumps(LocalPipeline(args.database,intake).process(batch_id),ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()
