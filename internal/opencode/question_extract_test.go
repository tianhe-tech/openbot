package opencode

import "testing"

// 真实生产事件样本（openbot.log 中 question.asked 的 properties 部分）。
const questionsArrayEvent = `{"id":"evt_20683f410002W7fmaF8fArlveu","type":"question.asked","properties":{"id":"que_20683f410001vEjzjw1y76gY7w","sessionID":"ses_df9835915ffeFErd9oNNACBtfT","questions":[{"question":"MotionForge 下一步优先做哪个方向？","header":"下一步方向","options":[{"label":"A. 质量止血","description":"换真实照片"},{"label":"C. 引擎化 M3/M5","description":"确定性时间轴"}],"multiple":true}],"tool":{"messageID":"msg_20682cd130014GZt5fcl0lZfAr","callID":"chatcmpl-tool-877cd17bb4be033f"}}}`

func TestExtractNormalQuestionParsesQuestionsArray(t *testing.T) {
	question, msg := ExtractNormalQuestion(questionsArrayEvent)
	if question == nil {
		t.Fatal("questions[] payload was not parsed")
	}
	if question.ID != "que_20683f410001vEjzjw1y76gY7w" {
		t.Fatalf("question id = %q", question.ID)
	}
	if question.SessionID != "ses_df9835915ffeFErd9oNNACBtfT" {
		t.Fatalf("session id = %q", question.SessionID)
	}
	if question.MessageID != "msg_20682cd130014GZt5fcl0lZfAr" {
		t.Fatalf("message id = %q", question.MessageID)
	}
	if question.Text != "MotionForge 下一步优先做哪个方向？" {
		t.Fatalf("text = %q", question.Text)
	}
	if len(question.Questions) != 1 || !question.Questions[0].Multiple {
		t.Fatalf("question items = %+v", question.Questions)
	}
	if len(question.Options) != 2 || question.Options[0] != "A. 质量止血" {
		t.Fatalf("options = %v", question.Options)
	}
	if msg == "" {
		t.Fatal("empty prompt message")
	}
}

func TestExtractNormalQuestionLegacyFormat(t *testing.T) {
	legacy := `{"type":"question.asked","properties":{"id":"que_legacy","sessionID":"ses_1","text":"继续吗？","options":["是","否"]}}`
	question, _ := ExtractNormalQuestion(legacy)
	if question == nil || question.Text != "继续吗？" || len(question.Options) != 2 {
		t.Fatalf("legacy payload = %+v", question)
	}
}

func TestExtractNormalQuestionRejectsEmptyPayload(t *testing.T) {
	if question, _ := ExtractNormalQuestion(`{"type":"question.asked","properties":{"id":"que_empty"}}`); question != nil {
		t.Fatalf("empty payload produced %+v", question)
	}
}

func TestExtractPermissionQuestion(t *testing.T) {
	event := `{"type":"permission.asked","properties":{"id":"per_1","sessionID":"ses_1","permission":"external_directory","patterns":["C:\\work\\*"],"metadata":{"parentDir":"C:\\work"},"tool":{"messageID":"msg_1"}}}`
	question, _ := ExtractPermissionQuestion(event)
	if question == nil || !question.IsPermission || question.ID != "per_1" {
		t.Fatalf("permission payload = %+v", question)
	}
	if question.Directory != `C:\work` {
		t.Fatalf("directory = %q", question.Directory)
	}
}
