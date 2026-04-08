"""Main pipeline orchestrator - runs all stages sequentially."""

import sys
import traceback
from pipeline.ingest import run_ingestion
from pipeline.transform import run_transformation
from pipeline.provision import run_provisioning
from pipeline.utils import get_logger

logger = get_logger()

def main():
    """Execute complete medallion pipeline."""
    logger.info("=" * 60)
    logger.info("NEDBANK DE CHALLENGE PIPELINE")
    logger.info("=" * 60)
    
    try:
        logger.info("\n[1/3] BRONZE LAYER - Ingestion")
        run_ingestion()
        
        logger.info("\n[2/3] SILVER LAYER - Transformation")
        run_transformation()
        
        logger.info("\n[3/3] GOLD LAYER - Dimensional Model")
        run_provisioning()
        
        logger.info("\n" + "=" * 60)
        logger.info("✅ PIPELINE COMPLETED SUCCESSFULLY")
        logger.info("=" * 60)
        sys.exit(0)
        
    except Exception as e:
        logger.error(f"\n❌ PIPELINE FAILED: {e}")
        logger.error(traceback.format_exc())
        sys.exit(1)

if __name__ == "__main__":
    main()
