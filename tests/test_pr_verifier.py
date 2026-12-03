import os, pytest
from unittest.mock import patch
from pr_verifier import review_diff

def test_review_diff_empty_approves_without_api_call():
    with patch ("pr_verifier.genai.Client") as mock_client:
        result = review_diff("   ")
        assert "## Verdict: APPROVE" in result
        mock_client.assert_not_called()

def test_review_diff_passes_system_instruction():
    with (
        patch.dict(os.environ, {"GEMINI_API_KEY":"test-key"}),
        patch("pr_verifier.genai.Client") as mock_client,
    ):
        mock_client.return_value.models.generate_content.return_value.text = "## Verdict: APPROVE"
        result = review_diff("+ x = 1")
        assert result == "## Verdict: APPROVE"
        sys_inst = mock_client.return_value.models.generate_content.call_args.kwargs["config"].system_instruction 
        assert "Mandatory Audit Checklist" in sys_inst
